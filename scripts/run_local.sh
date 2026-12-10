#!/usr/bin/env bash
# 本地直接启动排查 API（无需 Docker；需要 python3.8+ 与 gcc 编译出的 ELF）。
# 用法：scripts/run_local.sh [port]
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PORT="${1:-${PORT:-8080}}"

if [[ ! -x "$ROOT/gauge_sample/gauge_receiver" ]]; then
  "$ROOT/scripts/build_elf.sh"
fi

export HOST="${HOST:-0.0.0.0}"
export PORT="$PORT"
export GAUGE_BIN="${GAUGE_BIN:-$ROOT/gauge_sample/gauge_receiver}"
export DATA_DIR="${DATA_DIR:-$ROOT/data}"

cd "$ROOT"
echo "[run] starting diagnose-api on http://127.0.0.1:$PORT"
exec python3 -m diagnose_api.main
