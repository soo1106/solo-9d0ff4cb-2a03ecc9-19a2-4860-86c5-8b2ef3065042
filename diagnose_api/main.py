"""排查 API 启动入口。

环境变量：
  HOST        监听地址（默认 0.0.0.0）
  PORT        监听端口（默认 8080）
  GAUGE_BIN   检具 ELF 路径（默认仓库内 gauge_sample/gauge_receiver）
  DATA_DIR    轮次报告/审计目录（默认仓库内 data/）
"""

from __future__ import annotations

import os
import signal
import sys
import threading
from pathlib import Path

from .engine import RoundManager
from .server import build_server


def _default_gauge_bin() -> str:
    repo_root = Path(__file__).resolve().parents[1]
    return str(repo_root / "gauge_sample" / "gauge_receiver")


def main() -> int:
    host = os.environ.get("HOST", "0.0.0.0")
    port = int(os.environ.get("PORT", "8080"))
    gauge_bin = os.environ.get("GAUGE_BIN") or _default_gauge_bin()
    data_dir = os.environ.get("DATA_DIR") or \
        str(Path(__file__).resolve().parents[1] / "data")

    manager = RoundManager(gauge_bin=gauge_bin, data_dir=data_dir)
    httpd = build_server(host, port, manager)
    server_thread = threading.Thread(
        target=httpd.serve_forever, kwargs={"poll_interval": 0.5},
        name="http-server", daemon=True)
    server_thread.start()

    stop_event = threading.Event()

    def _request_stop(signum, frame):  # noqa: ANN001
        stop_event.set()

    signal.signal(signal.SIGTERM, _request_stop)
    signal.signal(signal.SIGINT, _request_stop)

    print("=" * 72, flush=True)
    print(" 光电检具信号触发 · 排查 API", flush=True)
    print(f"  listen      : http://{host}:{port}", flush=True)
    print(f"  dashboard   : http://127.0.0.1:{port}/", flush=True)
    print(f"  health      : http://127.0.0.1:{port}/api/health", flush=True)
    print(f"  gauge ELF   : {gauge_bin}", flush=True)
    print(f"  data dir    : {data_dir}", flush=True)
    print("  剧本        : 暂停期分批 [11,12] / [21,22]，再恢复排空", flush=True)
    print("=" * 72, flush=True)

    try:
        stop_event.wait()
    except KeyboardInterrupt:
        pass
    finally:
        print("\n[diagnose-api] shutting down ...", flush=True)
        manager.shutdown_all()
        httpd.shutdown()
        httpd.server_close()
        server_thread.join(timeout=3)
    return 0


if __name__ == "__main__":
    sys.exit(main())
