#!/usr/bin/env bash
# 命令行复现规定剧本的 curl 示例。
# 用法：scripts/demo_curl.sh [BASE_URL]
set -euo pipefail
BASE="${1:-${BASE_URL:-http://127.0.0.1:8080}}"

echo "== 健康检查 =="
curl -s "$BASE/api/health" | python3 -m json.tool

echo
echo "== 一键标准剧本（普通信号）：[11,12] -> [21,22] =="
curl -s -X POST "$BASE/api/scenarios/standard" \
  -H 'Content-Type: application/json' \
  -d '{"mode":"normal","exit_before_drain":false}' \
  | python3 -c 'import json,sys; d=json.load(sys.stdin); r=d["round"];
print("status:", r["status"]); print("receipts:", r["received_order"]);
print("verdicts:", {x["id"]:x["verdict"] for x in r["reconciliation"]});
[print("check", c["passed"], c["name"], "=>", c["actual"]) for c in d["checks"]]'

echo
echo "== 一键标准剧本（实时信号） =="
curl -s -X POST "$BASE/api/scenarios/standard" \
  -H 'Content-Type: application/json' \
  -d '{"mode":"realtime","exit_before_drain":false}' \
  | python3 -c 'import json,sys; d=json.load(sys.stdin); r=d["round"];
print("status:", r["status"]); print("receipts:", r["received_order"]);
print("verdicts:", {x["id"]:x["verdict"] for x in r["reconciliation"]})'

echo
echo "== 排空前退出注入（普通信号）：未收编号应保留待核 =="
curl -s -X POST "$BASE/api/scenarios/standard" \
  -H 'Content-Type: application/json' \
  -d '{"mode":"normal","exit_before_drain":true}' \
  | python3 -c 'import json,sys; d=json.load(sys.stdin); r=d["round"];
print("status:", r["status"]); print("receipts:", r["received_order"]);
print("verdicts:", {x["id"]:x["verdict"] for x in r["reconciliation"]})'

echo
echo "== 轮次列表 =="
curl -s "$BASE/api/rounds" | python3 -m json.tool | head -60
