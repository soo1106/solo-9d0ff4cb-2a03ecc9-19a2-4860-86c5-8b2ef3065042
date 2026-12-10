#!/usr/bin/env python3
"""排查 API 端到端验证器（仅用 Python 标准库）。

两种用法：
  1) 验证本地源码（自动拉起 API 子进程，使用仓库内 ELF）：
       python3 scripts/verify_scenario.py
  2) 验证已启动的服务（例如 docker compose 映射的 8080）：
       BASE_URL=http://127.0.0.1:8080 python3 scripts/verify_scenario.py

覆盖：
  - 规定剧本：普通信号 [11,12]/[21,22] 四次发送成功 -> 实收仅 [11] ->
    排空确认后 12/21/22 判 merged；
  - 实时信号 -> 按序实收 [11,12,21,22]，全部 received；
  - 排空前退出注入 -> 实收 [11]，其余 pending_verify（不得判合并）；
  - 待核之后下一轮仍可正常试跑；
  - 批次/轮次校验（32 上限、批内去重、轮内去重、非法模式、404）；
  - 仪表盘首页与健康检查。
"""

from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Dict, Optional, Tuple

ROOT = Path(__file__).resolve().parents[1]


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


# 未显式指定 VERIFY_PORT 时动态挑选空闲端口，避免与残留进程冲突。
CHECK_PORT = int(os.environ["VERIFY_PORT"]) if os.environ.get("VERIFY_PORT") \
    else free_port()
BASE_URL = os.environ.get("BASE_URL", "").rstrip("/")

_checks: list[Tuple[str, bool, str]] = []


def check(name: str, cond: bool, detail: Any = "") -> None:
    _checks.append((name, bool(cond), str(detail)))
    print(f"[{'PASS' if cond else 'FAIL'}] {name}"
          + (f"  -- {detail}" if detail != "" else ""), flush=True)


def api(method: str, path: str, body: Optional[Dict[str, Any]] = None,
        base: str = BASE_URL) -> Tuple[int, Any]:
    url = base + path
    data = json.dumps(body).encode("utf-8") if body is not None else None
    req = urllib.request.Request(
        url, data=data, method=method,
        headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            raw = resp.read().decode("utf-8")
            return resp.status, json.loads(raw) if raw else {}
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8")
        try:
            return exc.code, json.loads(raw)
        except json.JSONDecodeError:
            return exc.code, {"raw": raw}


def wait_health(base: str, timeout: float = 20.0) -> Dict[str, Any]:
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            status, data = api("GET", "/api/health", base=base)
            if status == 200 and data.get("status") == "ok":
                return data
        except Exception as exc:  # noqa: BLE001
            last = exc
        time.sleep(0.3)
    raise RuntimeError(f"API health check failed: {last}")


def run_standard(base: str, mode: str, exit_before: bool = False) -> Dict[str, Any]:
    status, data = api("POST", "/api/scenarios/standard",
                       {"mode": mode, "exit_before_drain": exit_before},
                       base=base)
    assert status == 200, f"scenario {mode} exit={exit_before} -> {status}: {data}"
    failed_checks = [c for c in data.get("checks", []) if not c.get("passed")]
    assert data.get("ok") is True and not failed_checks, \
        f"server-side scenario checks failed: {failed_checks}"
    return data["round"]


def verdict_map(round_snap: Dict[str, Any]) -> Dict[int, str]:
    return {item["id"]: item["verdict"]
            for item in round_snap["reconciliation"]}


def main() -> int:
    server_proc: Optional[subprocess.Popen] = None
    server_log = None
    data_dir = None
    base = BASE_URL

    if not base:
        data_dir = tempfile.mkdtemp(prefix="ogd-verify-data-")
        log_path = Path(data_dir) / "server.log"
        server_log = open(log_path, "wb")  # noqa: SIM115
        env = {**os.environ,
               "PORT": str(CHECK_PORT),
               "HOST": "127.0.0.1",
               "GAUGE_BIN": str(ROOT / "gauge_sample" / "gauge_receiver"),
               "DATA_DIR": data_dir,
               "PYTHONPATH": str(ROOT)}
        print(f"[verify] spawning local API on 127.0.0.1:{CHECK_PORT} "
              f"(data={data_dir})", flush=True)
        server_proc = subprocess.Popen(
            [sys.executable, "-m", "diagnose_api.main"],
            cwd=str(ROOT), env=env, stdout=server_log,
            stderr=subprocess.STDOUT)
        base = f"http://127.0.0.1:{CHECK_PORT}"
        try:
            health = wait_health(base)
        except Exception as exc:  # noqa: BLE001
            print(f"[verify] API 健康检查失败：{exc}", flush=True)
            try:
                server_proc.terminate()
                server_proc.wait(timeout=8)
            except Exception:  # noqa: BLE001
                server_proc.kill()
            if server_log is not None:
                server_log.close()
            print(Path(log_path).read_text(errors="replace")[-4000:])
            return 2
        check("健康检查报告 ELF 就绪", health.get("gauge_available") is True,
              health.get("gauge_bin"))
    else:
        print(f"[verify] using external BASE_URL={base}", flush=True)
        health = wait_health(base)
        check("健康检查通过", health.get("status") == "ok", health)

    try:
        # ---------- 0. 静态仪表盘 ----------
        try:
            with urllib.request.urlopen(base + "/", timeout=10) as resp:
                html = resp.read().decode("utf-8")
            check("仪表盘首页可访问且为中文排查台",
                  resp.status == 200 and "信号触发排查台" in html,
                  f"{len(html)} bytes")
        except Exception as exc:  # noqa: BLE001
            check("仪表盘首页可访问", False, exc)

        status, cfg = api("GET", "/api/config", base=base)
        check("配置接口返回两种信号与 32 上限",
              status == 200 and cfg.get("max_ids_per_batch") == 32
              and [m["mode"] for m in cfg["modes"]] == ["normal", "realtime"],
              cfg)

        # ---------- 1. 普通信号规定剧本 ----------
        r = run_standard(base, "normal", False)
        check("普通：轮次终态 drained", r["status"] == "drained", r["status"])
        batches = r["batches"]
        check("普通：恰有两批且编号顺序 [11,12]/[21,22]",
              [b["ids"] for b in batches] == [[11, 12], [21, 22]],
              [b["ids"] for b in batches])
        all_results = [x for b in batches for x in b["results"]]
        check("普通：四次发送全部 ok（触发程序每次都报成功）",
              len(all_results) == 4 and all(x["ok"] for x in all_results),
              [(x["id"], x["signal_name"], x["rc"], x["errno"])
               for x in all_results])
        check("普通：信号号为 SIGUSR1(10)", r["signal_no"] == 10, r["signal_no"])
        check("普通：实收顺序只有 [11]", r["received_order"] == [11],
              r["received_order"])
        v = verdict_map(r)
        check("普通：11 判 received", v.get(11) == "received", v)
        check("普通：12/21/22 排空后判 merged",
              all(v.get(i) == "merged" for i in (12, 21, 22)), v)
        check("普通：汇总 merged=3 received=1",
              r["summary"]["merged"] == 3 and r["summary"]["received"] == 1
              and r["summary"]["send_ok"] == 4, r["summary"])
        check("普通：诊断结论包含“合并”根因", "合并" in r["diagnosis"],
              r["diagnosis"])
        check("普通：收据事件带 order 与 si_code",
              r["receipts"][0]["order"] == 1
              and r["receipts"][0]["id"] == 11
              and r["receipts"][0]["si_code"] == -1,
              r["receipts"])

        # ---------- 2. 实时信号规定剧本 ----------
        r = run_standard(base, "realtime", False)
        check("实时：轮次终态 drained", r["status"] == "drained", r["status"])
        check("实时：信号号为 SIGRTMIN(34)", r["signal_no"] == 34,
              r["signal_no"])
        all_results = [x for b in r["batches"] for x in b["results"]]
        check("实时：四次发送全部 ok", all(x["ok"] for x in all_results),
              [(x["id"], x["errno"]) for x in all_results])
        check("实时：按实收顺序收到 [11,12,21,22]",
              r["received_order"] == [11, 12, 21, 22],
              r["received_order"])
        v = verdict_map(r)
        check("实时：四个编号全部 received，无 merged/pending",
              all(v.get(i) == "received" for i in (11, 12, 21, 22))
              and r["summary"]["merged"] == 0
              and r["summary"]["pending_verify"] == 0, v)
        check("实时：实收 order 为 1..4",
              [x["order"] for x in r["receipts"]] == [1, 2, 3, 4],
              [x["order"] for x in r["receipts"]])

        # ---------- 3. 排空前退出注入（普通） ----------
        r = run_standard(base, "normal", True)
        check("退出注入：终态 receiver_exited",
              r["status"] == "receiver_exited", r["status"])
        check("退出注入：实收 [11]", r["received_order"] == [11],
              r["received_order"])
        v = verdict_map(r)
        check("退出注入：11 已实收", v.get(11) == "received", v)
        check("退出注入：12/21/22 保留 pending_verify（不得判合并）",
              all(v.get(i) == "pending_verify" for i in (12, 21, 22)), v)
        check("退出注入：merged=0 pending=3",
              r["summary"]["merged"] == 0
              and r["summary"]["pending_verify"] == 3, r["summary"])
        check("退出注入：事件线包含 exit_before_drain",
              any(e.get("event") == "exit_before_drain"
                  for e in r["events"]),
              [e.get("event") for e in r["events"]])

        # ---------- 4. 待核之后下一轮仍可试跑（手动 API 全流程） ----------
        status, r = api("POST", "/api/rounds",
                        {"mode": "realtime", "drain_idle_ms": 200}, base=base)
        check("手动：创建轮次 201 且 paused",
              status == 201 and r["status"] == "paused"
              and r["gauge_pid"] is not None, (status, r.get("status")))
        rid = r["round_id"]
        status, r = api("POST", f"/api/rounds/{rid}/batches",
                        {"ids": [7, 8]}, base=base)
        check("手动：第一批 [7,8] 发送成功",
              status == 201 and [x["ok"] for x in r["batches"][-1]["results"]]
              == [True, True], status)
        status, r = api("POST", f"/api/rounds/{rid}/batches",
                        {"ids": [9, 10]}, base=base)
        check("手动：第二批 [9,10] 发送成功", status == 201)
        status, r = api("POST", f"/api/rounds/{rid}/resume",
                        {"wait_timeout": 15}, base=base)
        check("手动：恢复后 drained 且实收 [7,8,9,10]",
              status == 200 and r["status"] == "drained"
              and r["received_order"] == [7, 8, 9, 10],
              (status, r.get("status"), r.get("received_order")))

        # ---------- 5. 校验与错误路径 ----------
        status, r0 = api("POST", "/api/rounds", {"mode": "normal"}, base=base)
        rid0 = r0["round_id"]
        over32 = list(range(1, 34))
        status, data = api("POST", f"/api/rounds/{rid0}/batches",
                           {"ids": over32}, base=base)
        check("校验：单批 33 个编号被拒 400", status == 400, data.get("error"))
        status, data = api("POST", f"/api/rounds/{rid0}/batches",
                           {"ids": [1, 1]}, base=base)
        check("校验：批内重复编号被拒 400", status == 400, data.get("error"))
        status, data = api("POST", f"/api/rounds/{rid0}/batches",
                           {"ids": [1]}, base=base)
        check("校验：首批 [1] 接受", status == 201, status)
        status, data = api("POST", f"/api/rounds/{rid0}/batches",
                           {"ids": [1]}, base=base)
        check("校验：轮内重复编号被拒 409", status == 409, data.get("error"))
        status, data = api("POST", "/api/rounds", {"mode": "weird"}, base=base)
        check("校验：非法信号模式 400", status == 400, data.get("error"))
        status, data = api("GET", "/api/rounds/r-does-not-exist", base=base)
        check("校验：未知轮次 404", status == 404, data.get("error"))
        status, data = api("POST", f"/api/rounds/{rid0}/resume", {}, base=base)
        check("清理：校验轮次可正常恢复并对账",
              status == 200 and data["status"] == "drained"
              and data["received_order"] == [1],
              (status, data.get("status"), data.get("received_order")))

        # ---------- 6. 对照聚合端点 ----------
        status, cmp_data = api("POST", "/api/scenarios/comparison",
                               {"include_exit_case": True}, base=base)
        check("对照端点：HTTP 200 且 ok=true",
              status == 200 and cmp_data.get("ok") is True,
              (status, cmp_data.get("normal", {}).get("received_order"),
               cmp_data.get("realtime", {}).get("received_order")))
        check("对照端点：含三组完整轮次",
              set(cmp_data.get("full_rounds", {}).keys()) ==
              {"normal", "realtime", "exit_before_drain_normal"})

        status, rounds = api("GET", "/api/rounds", base=base)
        check("轮次列表非空且为数组",
              status == 200 and isinstance(rounds.get("rounds"), list)
              and len(rounds["rounds"]) >= 6,
              len(rounds.get("rounds", [])))

    finally:
        if server_proc is not None:
            server_proc.terminate()
            try:
                server_proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                server_proc.kill()
                server_proc.wait(timeout=5)
        if server_log is not None:
            server_log.close()

    failed = [c for c in _checks if not c[1]]
    print("\n" + "=" * 72)
    print(f"验证项 {len(_checks)} 个，通过 {len(_checks) - len(failed)}，"
          f"失败 {len(failed)}")
    if failed:
        print("失败项：")
        for name, _, detail in failed:
            print(f"  - {name} :: {detail}")
        return 1
    print("ALL_SCENARIO_CHECKS_PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
