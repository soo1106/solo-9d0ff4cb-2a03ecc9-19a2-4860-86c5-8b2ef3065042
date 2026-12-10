#!/usr/bin/env python3
"""并发与线程预算验证器（仅用 Python 标准库）。

验证两件事：

1) 32 个轮次同时处于 paused（各轮检具均已暂停、且无 HTTP 请求在途）时，
   排查服务进程的总线程数不超过 6。
2) 从 32 轮中挑两个实时信号轮次，各发送 [11,12] 后**并发**恢复：
   * 一轮启用“排空前退出”（exit_before_drain）；
   * 另一轮排空静默窗口 drain_idle_ms=2000。
   正常轮仍在等待排空时，提前退出轮的查询与落盘 report.json 就应显示
   11 已实收、12 待核（pending_verify）；正常轮确认排空后实收顺序为 [11,12]。

用法：
  python3 -I scripts/verify_thread_budget.py
      # 自动拉起本地 API，动态端口、临时 DATA_DIR
  BASE_URL=http://127.0.0.1:8080 SERVER_PID=<pid> DATA_DIR=./data \\
      python3 -I scripts/verify_thread_budget.py
      # 对已启动的服务（如 docker compose）验证；容器内 pid 用
      # SERVER_PID=<容器内主进程 pid> DATA_DIR=<容器 data 挂载到本机的路径>
"""

from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

ROOT = Path(__file__).resolve().parents[1]
BASE_URL = os.environ.get("BASE_URL", "").rstrip("/")
EXTERNAL_PID = os.environ.get("SERVER_PID")
EXTERNAL_DATA_DIR = os.environ.get("DATA_DIR")

THREAD_BUDGET = 6
ROUNDS = 32

_checks: List[Tuple[str, bool, str]] = []


def check(name: str, cond: bool, detail: Any = "") -> None:
    _checks.append((name, bool(cond), str(detail)))
    print(f"[{'PASS' if cond else 'FAIL'}] {name}"
          + (f"  -- {detail}" if detail != "" else ""), flush=True)


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def api(method: str, path: str, body: Optional[Dict[str, Any]] = None,
        base: str = BASE_URL) -> Tuple[int, Any]:
    url = base + path
    data = json.dumps(body).encode("utf-8") if body is not None else None
    req = urllib.request.Request(
        url, data=data, method=method,
        headers={"Content-Type": "application/json",
                 "Connection": "close"})
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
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
    last: Any = None
    while time.time() < deadline:
        try:
            status, data = api("GET", "/api/health", base=base)
            if status == 200 and data.get("status") == "ok":
                return data
        except Exception as exc:  # noqa: BLE001
            last = exc
        time.sleep(0.3)
    raise RuntimeError(f"API health check failed: {last}")


def thread_count(pid: int) -> int:
    return len(os.listdir(f"/proc/{pid}/task"))


def wait_threads_settled(pid: int, budget: int, timeout: float = 10.0) -> int:
    """等到线程数稳定不超过预算（HTTP 请求线程应已退出）。"""
    deadline = time.time() + timeout
    last = thread_count(pid)
    while time.time() < deadline:
        last = thread_count(pid)
        if last <= budget:
            return last
        time.sleep(0.2)
    return last


def main() -> int:
    server_proc: Optional[subprocess.Popen] = None
    server_log = None
    data_dir: Optional[Path] = None
    base = BASE_URL
    server_pid: Optional[int] = int(EXTERNAL_PID) if EXTERNAL_PID else None

    if not base:
        port = free_port()
        data_dir = Path(tempfile.mkdtemp(prefix="ogd-thread-budget-"))
        server_log = open(data_dir / "server.log", "wb")  # noqa: SIM115
        env = {**os.environ,
               "PORT": str(port), "HOST": "127.0.0.1",
               "GAUGE_BIN": str(ROOT / "gauge_sample" / "gauge_receiver"),
               "DATA_DIR": str(data_dir),
               "PYTHONPATH": str(ROOT)}
        server_proc = subprocess.Popen(
            [sys.executable, "-m", "diagnose_api.main"],
            cwd=str(ROOT), env=env, stdout=server_log,
            stderr=subprocess.STDOUT)
        server_pid = server_proc.pid
        base = f"http://127.0.0.1:{port}"
    elif EXTERNAL_DATA_DIR:
        data_dir = Path(EXTERNAL_DATA_DIR)

    try:
        wait_health(base)
        if server_pid is None:
            raise RuntimeError("需要 SERVER_PID 才能读取服务进程线程数")
        check("空载时服务线程数不超过预算",
              thread_count(server_pid) <= THREAD_BUDGET,
              thread_count(server_pid))

        # ---------- 1. 同时创建 32 个暂停轮次 ----------
        # 前两个故意设为实时信号，并分别带上“排空前退出”和 2s 静默窗口，
        # 后续并发恢复场景直接从这 32 轮中选取，不再额外建轮。
        # 顺序建轮保证恰好 32 个都处于 paused；线程数只与存活轮次相关，
        # 与建轮方式无关。
        created: List[Dict[str, Any]] = []
        errors: List[Any] = []
        for i in range(ROUNDS):
            if i == 0:
                body = {"mode": "realtime", "exit_before_drain": True}
            elif i == 1:
                body = {"mode": "realtime", "drain_idle_ms": 2000}
            else:
                body = {"mode": "normal", "drain_idle_ms": 400}
            status, data = api("POST", "/api/rounds", body, base=base)
            if status == 201:
                data["_index"] = i
                created.append(data)
            else:
                errors.append((i, status, data))

        check(f"同时创建 {ROUNDS} 个轮次全部成功（201）",
              len(created) == ROUNDS and not errors,
              {"created": len(created), "errors": errors[:3]})
        check(f"{ROUNDS} 个轮次全部处于 paused",
              len(created) == ROUNDS
              and all(r.get("status") == "paused" for r in created),
              [r.get("status") for r in created][:8])

        # 无 HTTP 请求在途时统计线程数。
        n = wait_threads_settled(server_pid, THREAD_BUDGET)
        check(f"{ROUNDS} 轮暂停且无请求在途时线程数 <= {THREAD_BUDGET}",
              n <= THREAD_BUDGET, n)
        status, health = api("GET", "/api/health", base=base)
        check(f"活动轮次数为 {ROUNDS}",
              health.get("rounds_active") == ROUNDS,
              health.get("rounds_active"))

        # ---------- 2. 两个实时轮次并发恢复 ----------
        exit_round = created[0]
        drain_round = created[1]
        rid_exit = exit_round["round_id"]
        rid_drain = drain_round["round_id"]
        check("两个实时轮次信号号为 SIGRTMIN(34)",
              exit_round["signal_no"] == 34 and drain_round["signal_no"] == 34,
              (exit_round["signal_no"], drain_round["signal_no"]))
        check("退出轮启用 exit_before_drain，正常轮静默窗口 2000ms",
              exit_round["exit_before_drain"] is True
              and exit_round["drain_idle_ms"] == 400
              and drain_round["exit_before_drain"] is False
              and drain_round["drain_idle_ms"] == 2000,
              (exit_round["exit_before_drain"],
               exit_round["drain_idle_ms"],
               drain_round["exit_before_drain"],
               drain_round["drain_idle_ms"]))

        for rid in (rid_exit, rid_drain):
            status, _ = api("POST", f"/api/rounds/{rid}/batches",
                            {"ids": [11, 12]}, base=base)
            check(f"轮 {rid[:8]} 发送 [11,12] 成功", status == 201, status)

        results: Dict[str, Tuple[int, Any]] = {}

        def resume_round(name: str, rid: str) -> None:
            results[name] = api("POST", f"/api/rounds/{rid}/resume",
                                {"wait_timeout": 20}, base=base)

        t_exit = threading.Thread(target=resume_round,
                                  args=("exit", rid_exit))
        t_drain = threading.Thread(target=resume_round,
                                   args=("drain", rid_drain))
        t_exit.start()
        t_drain.start()
        t_exit.join()

        # 提前退出轮已收口，此时正常轮（2s 静默窗口）应仍在等待排空。
        status_exit, snap_exit = results["exit"]
        check("提前退出轮恢复后终态 receiver_exited",
              status_exit == 200 and snap_exit["status"] == "receiver_exited",
              snap_exit.get("status"))
        check("提前退出轮查询：11 已实收、12 待核",
              snap_exit["received_order"] == [11]
              and snap_exit["reconciliation"]
              and {x["id"]: x["verdict"] for x in snap_exit["reconciliation"]}
              == {11: "received", 12: "pending_verify"},
              {x["id"]: x["verdict"] for x in snap_exit["reconciliation"]})

        status_drain_live, snap_drain_live = api(
            "GET", f"/api/rounds/{rid_drain}", base=base)
        check("正常轮此刻仍在等待排空（resuming）",
              snap_drain_live["status"] == "resuming",
              snap_drain_live["status"])
        check("正常轮此时尚未把 12 判为合并/待核（排空未确认）",
              all(x["verdict"] is None
                  for x in snap_drain_live["reconciliation"]),
              [x["verdict"] for x in snap_drain_live["reconciliation"]])

        if data_dir is not None:
            report_path = data_dir / "rounds" / rid_exit / "report.json"
            deadline = time.time() + 5
            report = {}
            while time.time() < deadline:
                if report_path.is_file():
                    try:
                        report = json.loads(report_path.read_text("utf-8"))
                        if report.get("status") == "receiver_exited":
                            break
                    except json.JSONDecodeError:
                        pass
                time.sleep(0.05)
            report_v = {x["id"]: x["verdict"]
                        for x in report.get("reconciliation", [])}
            check("提前退出轮落盘 report.json：11 已实收、12 待核",
                  report.get("status") == "receiver_exited"
                  and report.get("received_order") == [11]
                  and report_v == {11: "received", 12: "pending_verify"},
                  {"status": report.get("status"),
                   "received_order": report.get("received_order"),
                   "verdicts": report_v})
        else:
            check("提前退出轮落盘 report.json：11 已实收、12 待核",
                  False, "未提供 DATA_DIR，无法读取 report.json")

        t_drain.join()
        status_drain, snap_drain = results["drain"]
        check("正常轮恢复后终态 drained",
              status_drain == 200 and snap_drain["status"] == "drained",
              snap_drain.get("status"))
        check("正常轮确认排空后实收顺序为 [11,12]",
              snap_drain["received_order"] == [11, 12],
              snap_drain["received_order"])
        v_drain = {x["id"]: x["verdict"]
                   for x in snap_drain["reconciliation"]}
        check("正常轮两编号均判 received",
              v_drain == {11: "received", 12: "received"}, v_drain)

        # ---------- 3. 回到 32 轮暂停态再量一次线程数 ----------
        n2 = wait_threads_settled(server_pid, THREAD_BUDGET)
        check(f"并发恢复后 32 轮仍暂停，线程数仍 <= {THREAD_BUDGET}",
              n2 <= THREAD_BUDGET, n2)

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
        for name, _, detail in failed:
            print(f"  - {name} :: {detail}")
        return 1
    print("ALL_THREAD_BUDGET_CHECKS_PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
