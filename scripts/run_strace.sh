#!/usr/bin/env bash
# 用 strace 核对：关掉的 UDP 端口 与 实际报错的系统调用。
#
# 容器内：  /opt/udp-inspection/scripts/run_strace.sh legacy
# 本地：    BASE=http://127.0.0.1:8080 ./scripts/run_strace.sh fixed
#
# 产出：reports/strace-<engine>-<时间戳>.log 及摘要到 stdout
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
ENGINE="${1:-legacy}"          # legacy | fixed
CLOSED_PROBE="${CLOSED_PROBE:-probe-3}"
BASE="${BASE:-http://127.0.0.1:8080}"
REPORT_DIR="${REPORT_DIR:-$ROOT_DIR/reports}"
mkdir -p "$REPORT_DIR"

# 选择 strace（容器里是系统 strace；本地沙箱允许用 LOCAL_STRACE 指定解压版）
STRACE_BIN="${LOCAL_STRACE:-strace}"
PYTHON_BIN="${PYTHON_BIN:-python3}"
if [[ -f /opt/udp-inspection/app/cli.py ]]; then
  APP_DIR="/opt/udp-inspection"
else
  APP_DIR="$ROOT_DIR"
fi

echo ">> 1) 通过 API 关闭 $CLOSED_PROBE 的 UDP 端口（其余三台 echo）"
curl -sS -X POST "$BASE/api/probes/mode" -H 'Content-Type: application/json' \
  -d '{"modes":{"probe-1":"echo","probe-2":"echo","probe-3":"closed","probe-4":"echo"}}' \
  | python3 -c 'import json,sys;print("   ",json.load(sys.stdin))'
sleep 0.3

TRACE="$REPORT_DIR/strace-$ENGINE-$(date +%H%M%S).log"
echo ">> 2) strace 跟踪探测端 $ENGINE 巡检（网络相关系统调用 + 线程）"
cd "$APP_DIR"
# -f 跟线程；-yy 打印 fd 对应的 socket 五元组；-tt 微秒时间戳；-e 只留网络调用
"$STRACE_BIN" -f -yy -tt -o "$TRACE" \
  -e trace=socket,connect,sendto,recvfrom,recvmsg,sendmsg,close \
  "$PYTHON_BIN" -m app.cli "$ENGINE" > "$TRACE.summary.json" 2>/dev/null || true

echo ">> 3) strace 摘要"
echo "   -- sendto/connect 目标端口分布 --"
grep -oE '(sendto|connect)\([^)]*sin_port=htons\((390[1-4])\)' "$TRACE" \
  | sed -E 's/\(.*htons/ -> port/' | sort | uniq -c | sed 's/^/   /' || true
echo "   -- 报错行（ECONNREFUSED 等）及其 fd/socket 对端 --"
grep -nE 'ECONNREFUSED|EAGAIN' "$TRACE" | sed 's/^/   /' || true
echo "   -- fd 与端口对应（connect 行）--"
grep -E 'connect\(' "$TRACE" | grep -oE '^[0-9]+ +[0-9:.]+ +connect\([0-9]+.*sin_port=htons\(390[1-4]\)' \
  | sed 's/^/   /' || true

echo ">> 4) 巡检判定结果"
sed 's/^/   /' "$TRACE.summary.json"
echo ">> 完整 strace 日志：$TRACE"
