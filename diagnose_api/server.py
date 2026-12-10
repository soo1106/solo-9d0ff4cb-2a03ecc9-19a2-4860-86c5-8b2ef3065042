"""基于标准库 http.server 的排查 API 服务（零第三方依赖）。"""

from __future__ import annotations

import json
import os
import threading
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Dict, Optional
from urllib.parse import urlparse

from . import __version__
from .engine import (MAX_IDS_PER_BATCH, MODES, RoundError, RoundManager)
from .signals import SIGNAL_BY_MODE, SIGNAL_NAME, SIGNAL_NORMAL, SIGNAL_REALTIME

WEB_DIR = Path(__file__).resolve().parent / "web"

# 任务规定的标准复现剧本：暂停期间先发 11、12，再发 21、22。
SCRIPTED_BATCHES = [[11, 12], [21, 22]]


def build_server(host: str, port: int, manager: RoundManager) -> ThreadingHTTPServer:
    handler = make_handler(manager)

    class DiagnoseServer(ThreadingHTTPServer):
        # 台架并行试跑时会同时建多轮；默认 backlog=5 会让并发建轮
        # 在 TCP 层被重置，这里放大到足以覆盖 32 路并发请求。
        request_queue_size = 128
        daemon_threads = True
        allow_reuse_address = True

    httpd = DiagnoseServer((host, port), handler)
    return httpd


def make_handler(manager: RoundManager):
    class DiagnoseHandler(BaseHTTPRequestHandler):
        server_version = f"OpticalGaugeDiagnose/{__version__}"
        protocol_version = "HTTP/1.1"

        # 静默默认访问日志，改用我们自己的审计；保留错误输出。
        def log_message(self, fmt: str, *args: Any) -> None:
            manager.audit(None, "http", {"line": fmt % args})

        # ------------------------------------------------------------ helpers
        def _send_json(self, obj: Any, status: int = 200) -> None:
            body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def _send_html(self, html: bytes, status: int = 200) -> None:
            self.send_response(status)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(html)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(html)

        def _read_json(self) -> Dict[str, Any]:
            length = int(self.headers.get("Content-Length") or 0)
            if length <= 0:
                return {}
            if length > 1 << 20:  # 1 MiB 上限，足够批次请求
                raise RoundError(413, "request body too large")
            raw = self.rfile.read(length)
            try:
                data = json.loads(raw.decode("utf-8"))
            except (json.JSONDecodeError, UnicodeDecodeError) as exc:
                raise RoundError(400, f"invalid JSON body: {exc}")
            if not isinstance(data, dict):
                raise RoundError(400, "JSON body must be an object")
            return data

        def _handle_round_error(self, exc: RoundError) -> None:
            self._send_json({"error": exc.message,
                             "code": exc.status_code},
                            status=exc.status_code)

        # ------------------------------------------------------------ GET
        def do_GET(self) -> None:  # noqa: N802
            try:
                parsed = urlparse(self.path)
                path = parsed.path.rstrip("/") or "/"
                if path == "/":
                    self._serve_index()
                    return
                if path == "/index.html":
                    self._serve_index()
                    return
                if path == "/api/health":
                    self._send_json(self._health())
                    return
                if path == "/api/config":
                    self._send_json(self._config())
                    return
                if path == "/api/rounds":
                    self._send_json({"rounds": manager.list_rounds()})
                    return
                if path.startswith("/api/rounds/"):
                    parts = path.split("/")
                    # /api/rounds/<id>  or /api/rounds/<id>/receipts
                    rid = parts[3]
                    if len(parts) == 4:
                        r = manager.get(rid)
                        self._send_json(manager.snapshot(r))
                        return
                    if len(parts) == 5 and parts[4] == "receipts":
                        r = manager.get(rid)
                        snap = manager.snapshot(r)
                        self._send_json({"round_id": rid,
                                         "receipts": snap["receipts"],
                                         "received_order": snap["received_order"]})
                        return
                self._send_json({"error": "not found", "path": path}, 404)
            except RoundError as exc:
                self._handle_round_error(exc)
            except BrokenPipeError:
                pass
            except Exception as exc:  # 兜底，避免连接挂起
                try:
                    self._send_json({"error": f"internal error: {exc}"}, 500)
                except Exception:
                    pass

        # ------------------------------------------------------------ POST
        def do_POST(self) -> None:  # noqa: N802
            try:
                parsed = urlparse(self.path)
                path = parsed.path.rstrip("/") or "/"
                body = self._read_json()

                if path == "/api/rounds":
                    mode = body.get("mode", "normal")
                    exit_before_drain = bool(body.get("exit_before_drain", False))
                    drain_idle_ms = int(body.get("drain_idle_ms", 400))
                    r = manager.create_round(mode, exit_before_drain,
                                              drain_idle_ms)
                    self._send_json(manager.snapshot(r), status=201)
                    return

                if path == "/api/scenarios/standard":
                    self._run_standard_scenario(body)
                    return

                if path == "/api/scenarios/comparison":
                    self._run_comparison(body)
                    return

                if path.startswith("/api/rounds/"):
                    parts = path.split("/")
                    if len(parts) >= 4:
                        rid = parts[3]
                        r = manager.get(rid)
                        if len(parts) == 5 and parts[4] == "batches":
                            ids = body.get("ids")
                            manager.add_batch(r, ids)
                            self._send_json(manager.snapshot(r), status=201)
                            return
                        if len(parts) == 5 and parts[4] == "resume":
                            timeout = float(body.get("wait_timeout", 20.0))
                            manager.resume(r, wait_timeout=timeout)
                            self._send_json(manager.snapshot(r))
                            return
                        if len(parts) == 5 and parts[4] == "cancel":
                            manager.cancel(r)
                            self._send_json(manager.snapshot(r))
                            return

                self._send_json({"error": "not found", "path": path}, 404)
            except RoundError as exc:
                self._handle_round_error(exc)
            except (ValueError, TypeError) as exc:
                self._send_json({"error": f"bad request: {exc}"}, 400)
            except BrokenPipeError:
                pass
            except Exception as exc:
                try:
                    self._send_json({"error": f"internal error: {exc}"}, 500)
                except Exception:
                    pass

        # ------------------------------------------------------------ static
        def _serve_index(self) -> None:
            index = WEB_DIR / "index.html"
            try:
                self._send_html(index.read_bytes())
            except OSError:
                self._send_html(
                    "<h1>diagnose-api</h1><p>web/index.html missing</p>"
                    .encode(), status=500)

        # ------------------------------------------------------------ meta
        def _health(self) -> Dict[str, Any]:
            gauge_ok = Path(manager.gauge_bin).is_file() and \
                os.access(manager.gauge_bin, os.X_OK)
            return {
                "status": "ok",
                "service": "optical-gauge-signal-diagnose",
                "version": __version__,
                "gauge_bin": manager.gauge_bin,
                "gauge_available": gauge_ok,
                "rounds_active": manager.active_round_count(),
            }

        def _config(self) -> Dict[str, Any]:
            return {
                "modes": [
                    {"mode": m,
                     "signal": SIGNAL_BY_MODE[m],
                     "signal_name": SIGNAL_NAME[SIGNAL_BY_MODE[m]],
                     "queueing": m == "realtime",
                     "description": (
                         "实时信号：内核排队，每个 sigqueue 实例按序投递"
                         if m == "realtime"
                         else "普通信号：不排队，暂停期间重复实例被合并，"
                              "仅保留首个待决实例")}
                    for m in MODES
                ],
                "max_ids_per_batch": MAX_IDS_PER_BATCH,
                "scripted_batches": SCRIPTED_BATCHES,
                "verdicts": ["received", "merged", "pending_verify",
                             "send_failed"],
                "verdict_rule": {
                    "received": "发送成功且编号出现在实收序列中",
                    "merged": "排空已确认后，发送成功但未收到；普通信号合并",
                    "pending_verify": "排空未确认（接收端先退出/超时/取消），"
                                      "保留待核，下一轮可继续试跑",
                    "send_failed": "触发系统调用返回错误（见 errno）",
                },
            }

        # ------------------------------------------------------------ scenarios
        def _run_standard_scenario(self, body: Dict[str, Any]) -> None:
            mode = body.get("mode", "normal")
            exit_before_drain = bool(body.get("exit_before_drain", False))
            if mode not in MODES:
                raise RoundError(400, f"mode must be one of {list(MODES)}")
            r = manager.create_round(mode, exit_before_drain=exit_before_drain)
            for ids in SCRIPTED_BATCHES:
                manager.add_batch(r, list(ids))
            manager.resume(r)
            snap = manager.snapshot(r)
            checks = self._expected_checks(mode, exit_before_drain, snap)
            self._send_json({
                "ok": all(c["passed"] for c in checks),
                "scenario": "scripted_11_12_then_21_22",
                "mode": mode,
                "exit_before_drain": exit_before_drain,
                "script": {"batches": SCRIPTED_BATCHES,
                           "note": "暂停期间先发 11、12，再发 21、22"},
                "checks": checks,
                "round": snap,
            })

        def _run_comparison(self, body: Dict[str, Any]) -> None:
            exit_case = bool(body.get("include_exit_case", True))
            reports = {}
            for mode in ("normal", "realtime"):
                r = manager.create_round(mode, exit_before_drain=False)
                for ids in SCRIPTED_BATCHES:
                    manager.add_batch(r, list(ids))
                manager.resume(r)
                reports[mode] = manager.snapshot(r)
            exit_report = None
            if exit_case:
                r = manager.create_round("normal", exit_before_drain=True)
                for ids in SCRIPTED_BATCHES:
                    manager.add_batch(r, list(ids))
                manager.resume(r)
                exit_report = manager.snapshot(r)

            def brief(snap: Dict[str, Any]) -> Dict[str, Any]:
                return {
                    "round_id": snap["round_id"],
                    "status": snap["status"],
                    "received_order": snap["received_order"],
                    "summary": snap["summary"],
                    "diagnosis": snap["diagnosis"],
                }

            self._send_json({
                "ok": (reports["normal"]["received_order"] == [11]
                       and reports["realtime"]["received_order"]
                       == [11, 12, 21, 22]),
                "scenario": "comparison_normal_vs_realtime",
                "normal": brief(reports["normal"]),
                "realtime": brief(reports["realtime"]),
                "exit_before_drain_normal": brief(exit_report)
                if exit_report else None,
                "full_rounds": {
                    "normal": reports["normal"],
                    "realtime": reports["realtime"],
                    "exit_before_drain_normal": exit_report,
                },
            })

        @staticmethod
        def _expected_checks(mode: str, exit_before_drain: bool,
                             snap: Dict[str, Any]) -> list:
            sent_count_ok = snap["summary"]["send_ok"] == 4
            all_send_ok = all(x["ok"] for b in snap["batches"]
                              for x in b["results"])
            batches_ok = [b["ids"] for b in snap["batches"]] == SCRIPTED_BATCHES
            batches_ok = [b["ids"] for b in snap["batches"]] == SCRIPTED_BATCHES
            if exit_before_drain:
                expected_receipts = [11]
                expected_status = "receiver_exited"
                expected_verdicts = {11: "received", 12: "pending_verify",
                                     21: "pending_verify", 22: "pending_verify"}
            elif mode == "normal":
                expected_receipts = [11]
                expected_status = "drained"
                expected_verdicts = {11: "received", 12: "merged",
                                     21: "merged", 22: "merged"}
            else:
                expected_receipts = [11, 12, 21, 22]
                expected_status = "drained"
                expected_verdicts = {i: "received" for i in expected_receipts}

            verdict_by_id = {x["id"]: x["verdict"]
                             for x in snap["reconciliation"]}
            return [
                {"name": "两批发送顺序为 [11,12] / [21,22]",
                 "passed": batches_ok, "actual": [b["ids"] for b in snap["batches"]]},
                {"name": "四次触发系统调用均发送成功",
                 "passed": all_send_ok and sent_count_ok,
                 "actual": snap["summary"]},
                {"name": f"轮次终态为 {expected_status}",
                 "passed": snap["status"] == expected_status,
                 "actual": snap["status"]},
                {"name": f"实收顺序 == {expected_receipts}",
                 "passed": snap["received_order"] == expected_receipts,
                 "actual": snap["received_order"]},
                {"name": "编号判定符合规则",
                 "passed": all(verdict_by_id.get(i) == v
                               for i, v in expected_verdicts.items()),
                 "actual": verdict_by_id},
            ]

    return DiagnoseHandler


# 供 main / 测试使用的便捷入口。
def serve_forever(host: str, port: int, manager: RoundManager) -> ThreadingHTTPServer:
    httpd = build_server(host, port, manager)
    thread = threading.Thread(target=httpd.serve_forever, daemon=True,
                              name="http-server")
    thread.start()
    return httpd
