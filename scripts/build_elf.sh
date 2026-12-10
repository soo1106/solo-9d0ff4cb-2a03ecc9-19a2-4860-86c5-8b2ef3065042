#!/usr/bin/env bash
# 编译光电检具 Linux ELF 样例（gauge_receiver 接收端 + trigger_send 触发端）。
# 用法：scripts/build_elf.sh
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SRC_DIR="$ROOT/gauge_sample"
CC="${CC:-gcc}"

echo "[build] using $($CC --version | head -1)"
$CC -O2 -Wall -Wextra -std=c11 \
    -o "$SRC_DIR/gauge_receiver" "$SRC_DIR/gauge_receiver.c"
$CC -O2 -Wall -Wextra -std=c11 \
    -o "$SRC_DIR/trigger_send" "$SRC_DIR/trigger_send.c"
chmod +x "$SRC_DIR/gauge_receiver" "$SRC_DIR/trigger_send"

echo "[build] ELF artifacts:"
file "$SRC_DIR/gauge_receiver" "$SRC_DIR/trigger_send"
echo "[build] done."
