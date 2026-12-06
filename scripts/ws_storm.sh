#!/usr/bin/env bash
# 复现“3.9.6 的事件订阅者异常断开后拖垮 Server”：在空栈上只打事件，外加反复建断的 WebSocket 订阅者。
#
# 每个版本用 docker/compose.single.yml 起一个独立的小栈（各自的 PG），同场对照。不注册任何 Deployment，
# 所以 Server 只在处理事件。结束后打印每个版本的接收量、POST p95、订阅者收包数，以及 Server 日志里
# `socket.send() raised exception` 的行数——3.9.6 的问题就是这个数字会飙到几十万，3.6.x 是 0。
#
#   make run-ws-storm                          # 纯内存 3.6.8 vs 3.9.6：200 ev/s × 3 分钟，5 个订阅者，一半的连接不发 close 帧直接断
#   WS_ABRUPT_RATIO=0 make run-ws-storm        # 订阅者都正常关闭再重连：两个版本都不出问题
#   WS_HOLD=110 WS_PAUSE=20 make run-ws-storm  # 订阅者保持长连接：两个版本都不出问题
#
# 可用环境变量：
#   WS_VERSIONS       “标签 镜像”对，逗号分隔（默认纯内存 3.6.8 的实验室镜像和官方 3.9.6）
#   WS_RATE           每个 Server 的事件速率，ev/s（默认 200）
#   WS_DURATION       风暴时长（默认 3m）
#   WS_CLIENTS        每个 Server 的 WebSocket 订阅者数（默认 5）
#   WS_ABRUPT_RATIO   多少比例的断开不走 close 帧，0～1（默认 0.5）
#   WS_HOLD / WS_PAUSE  订阅保持时长、重连间隔，秒（默认沿用 event_storm.py 的 3 / 0.5）
#   WS_PORT / WS_PG_PORT   宿主机起始端口，按版本顺序依次 +1（默认 4310 / 5440）
#   WS_OUT            输出目录（默认 data/ws-storm）
set -uo pipefail

cd "$(dirname "$0")/.."
PY=.venv/bin/python
WS_VERSIONS="${WS_VERSIONS:-368 prefect-368-redis8-lab/prefect:3.6.8-redis0.2.11,396 prefecthq/prefect:3.9.6-python3.12}"
WS_RATE="${WS_RATE:-200}"
WS_DURATION="${WS_DURATION:-3m}"
WS_CLIENTS="${WS_CLIENTS:-5}"
WS_ABRUPT_RATIO="${WS_ABRUPT_RATIO:-0.5}"
WS_PORT="${WS_PORT:-4310}"
WS_PG_PORT="${WS_PG_PORT:-5440}"
WS_OUT="${WS_OUT:-data/ws-storm}"

log() { echo "[ws-storm] $(date -u +%T) $*"; }

tags=(); images=(); servers=(); containers=(); projects=()
index=0
IFS=',' read -r -a pairs <<< "$WS_VERSIONS"
for pair in "${pairs[@]}"; do
  read -r tag image <<< "$pair"
  [ -n "$tag" ] && [ -n "$image" ] || { echo "WS_VERSIONS 格式不对：'$pair'，应为 '标签 镜像'" >&2; exit 1; }
  tags+=("$tag"); images+=("$image"); projects+=("prefect-ws$tag")
  servers+=("v$tag=http://127.0.0.1:$((WS_PORT + index))")
  containers+=("server-single-ws$tag")
  index=$((index + 1))
done
all_containers=$(IFS=,; echo "${containers[*]}")
all_servers=$(IFS=,; echo "${servers[*]}")

cleanup() {
  for i in "${!tags[@]}"; do
    SERVER_TAG="ws${tags[$i]}" SERVER_IMAGE="${images[$i]}" SERVER_PORT=$((WS_PORT + i)) PG_PORT=$((WS_PG_PORT + i)) \
      docker compose -f docker/compose.single.yml -p "${projects[$i]}" down -v --remove-orphans >/dev/null 2>&1 || true
  done
}
trap cleanup EXIT

[ -x "$PY" ] || { echo "缺少宿主机虚拟环境，请先执行 make venv" >&2; exit 1; }
rm -rf "$WS_OUT" && mkdir -p "$WS_OUT/logs"
{
  echo "date_utc=$(date -u +%FT%TZ)"
  echo "versions=$WS_VERSIONS"
  echo "rate=$WS_RATE duration=$WS_DURATION ws_clients=$WS_CLIENTS ws_abrupt_ratio=$WS_ABRUPT_RATIO ws_hold=${WS_HOLD:-<默认>} ws_pause=${WS_PAUSE:-<默认>}"
} > "$WS_OUT/params.txt"
cp "$0" "$WS_OUT/run.sh"

for i in "${!tags[@]}"; do
  SERVER_TAG="ws${tags[$i]}" SERVER_IMAGE="${images[$i]}" SERVER_PORT=$((WS_PORT + i)) PG_PORT=$((WS_PG_PORT + i)) \
    docker compose -f docker/compose.single.yml -p "${projects[$i]}" up -d --wait > "$WS_OUT/logs/up-${tags[$i]}.log" 2>&1 \
    || { echo "起 ${tags[$i]} 失败，见 $WS_OUT/logs/up-${tags[$i]}.log" >&2; exit 1; }
done
# /api/health 不查库：等到能读 deployment 表再开压
for server in "${servers[@]}"; do
  url="${server#*=}/api/deployments/count"
  until curl -s --noproxy '*' -m 5 -o /dev/null -w '%{http_code}' -X POST -H 'content-type: application/json' -d '{}' "$url" 2>/dev/null | grep -q 200; do
    log "等待 ${server%%=*} 就绪……"; sleep 3
  done
done
log "两个栈已就绪，先空转 40 秒让后台服务都起来"
sleep 40

"$PY" telemetry/collector.py --no-redis --containers "$all_containers" --out "$WS_OUT/metrics.csv" > "$WS_OUT/logs/collector.log" 2>&1 &
collector=$!
sleep 5
log "事件风暴：$WS_RATE ev/s × $WS_DURATION，每个 Server $WS_CLIENTS 个订阅者，异常断开比例 $WS_ABRUPT_RATIO"
"$PY" loadgen/event_storm.py --servers "$all_servers" --rate "$WS_RATE" --payload-kb 3.5 --duration "$WS_DURATION" \
  --ws-clients "$WS_CLIENTS" --ws-abrupt-ratio "$WS_ABRUPT_RATIO" ${WS_HOLD:+--ws-hold "$WS_HOLD"} ${WS_PAUSE:+--ws-pause "$WS_PAUSE"} \
  --out "$WS_OUT/storm.csv" > "$WS_OUT/logs/storm.log" 2>&1
sleep 20
kill -TERM "$collector" 2>/dev/null; wait "$collector" 2>/dev/null

: > "$WS_OUT/warnings.csv"
for i in "${!tags[@]}"; do
  docker logs "${containers[$i]}" > "$WS_OUT/logs/server-${tags[$i]}.log" 2>&1 || true
  echo "${tags[$i]},$(grep -c 'socket.send() raised exception' "$WS_OUT/logs/server-${tags[$i]}.log")" >> "$WS_OUT/warnings.csv"
done

"$PY" - "$WS_OUT" <<'PYEOF'
import csv
import sys
import unicodedata
from pathlib import Path

import pandas as pd

out = Path(sys.argv[1])
storm = pd.read_csv(out / "storm.csv")
warnings = dict(csv.reader(open(out / "warnings.csv")))
number = lambda value: f"{value:,.0f}"
print(f"\n==== 事件 + WebSocket 订阅者：各版本的表现（{out}）====")
rows = [["版本", "接收事件", "失败/跳过批次", "POST p50 中位数", "POST p95 中位数", "订阅者共收到", "socket.send 警告行数"]]
for tag, count in warnings.items():
    prefix = f"v{tag}_"
    column = lambda name: prefix + name
    rows.append([
        tag, number(storm[column("events_total")].fillna(0).iloc[-1]),
        f"{number(storm[column('err')].fillna(0).sum())} / {number(storm[column('skipped')].fillna(0).sum())}",
        f"{storm[column('p50_ms')].median():,.0f} ms", f"{storm[column('p95_ms')].median():,.0f} ms",
        number(storm[column("ws_rx")].fillna(0).sum()), number(int(count)),
    ])
def display_width(text):  # 中文按 2 列计，表头才对得齐
    return sum(2 if unicodedata.east_asian_width(char) in "WF" else 1 for char in text)


def pad(text, width):
    return " " * max(0, width - display_width(text)) + text


widths = [max(display_width(row[i]) for row in rows) for i in range(len(rows[0]))]
for n, row in enumerate(rows):
    print("  ".join(pad(cell, width) for cell, width in zip(row, widths)))
    if n == 0:
        print("  ".join("-" * width for width in widths))
PYEOF
log "完成"
