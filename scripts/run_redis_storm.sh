#!/usr/bin/env bash
# 组合乙的纯风暴对照：在空栈上（不注册任何 Deployment）只打事件，量三组“Server + 自带 Redis”的
# 事件写入延迟和过载行为，和 12-05 的双栈结果（内存 10.5 ms vs prefect-redis 0.2.11 81.7 ms）同口径。
#
#   B  server-redis       3.6.8  + prefect-redis 0.2.11   F  server-redis-3629  3.6.29 + 0.2.11
#   E  server-redis-396   3.9.6  + prefect-redis 0.3.2
#
# 需要先：make down && REDIS_APPENDONLY=yes make up-redis-ab（必须是干净的新栈，库里不能有 Deployment；
# 调度负载会和事件消费者抢 CPU，p95 就不是“写事件”本身的延迟了，见 run_redis_ab.sh 的结果）。
#
#   1) 200 ev/s × 5 分钟：三组的 p95 写入延迟
#   2) 1000 ev/s × 3 分钟：Redis 写满 / 拒写
#   3) 停压后观察 4 分钟：XLEN、Redis 内存回落（自愈时间）
#
# 用法：DATA=data/redis-ab-storm make run-redis-storm   （可用 STORM_A / STORM_B / TAIL 覆盖各阶段时长）
set -euo pipefail

cd "$(dirname "$0")/.."
PY=.venv/bin/python
DATA="${DATA:-data/redis-ab-storm}"
STORM_A="${STORM_A:-5m}"
STORM_B="${STORM_B:-3m}"
TAIL="${TAIL:-4m}"
PASSWORD="${REDIS_PASSWORD:-lab_redis_pwd}"
SERVERS="redis=http://127.0.0.1:${REDIS_STACK_PORT:-4201},redis3629=http://127.0.0.1:${REDIS3629_STACK_PORT:-4204},redis396=http://127.0.0.1:${REDIS396_STACK_PORT:-4205}"
CONTAINERS="server-redis,server-redis-3629,server-redis-396"
TITLE="Event storm only (no scheduling load): 3.6.8 + prefect-redis 0.2.11 (B) vs 3.6.29 + 0.2.11 (F) vs 3.9.6 + 0.3.2 (E)"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --data) DATA="$2"; shift 2 ;;
    -h|--help) sed -n '2,18p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) echo "未知参数: $1" >&2; exit 1 ;;
  esac
done

log() { echo "[run-redis-storm] $(date -u +%FT%TZ) $*"; }
samplers=()
stop_all() { for pid in "${samplers[@]}"; do kill -TERM "$pid" 2>/dev/null || true; done; }
trap stop_all EXIT

IFS=',' read -r -a container_list <<< "$CONTAINERS"
for container in "${container_list[@]}"; do
  docker inspect -f '{{.State.Running}}' "$container" 2>/dev/null | grep -q true \
    || { echo "容器 $container 不存在或未运行，请先执行 make up-redis-ab" >&2; exit 1; }
done
for target in ${SERVERS//,/ }; do
  url="${target#*=}/api/deployments/count"
  until curl -s --noproxy '*' -m 5 -o /dev/null -w '%{http_code}' -X POST -H 'content-type: application/json' -d '{}' "$url" 2>/dev/null | grep -q 200; do
    (( SECONDS < 120 )) || { echo "$url 在 120s 内没有就绪" >&2; exit 1; }
    sleep 2
  done
done

rm -rf "$DATA" && mkdir -p "$DATA/logs"
{
  echo "date_utc=$(date -u +%FT%TZ)"
  echo "servers=$SERVERS（空栈，不注册 Deployment）"
  echo "storm A: 200 ev/s x $STORM_A; storm B: 1000 ev/s x $STORM_B; tail $TAIL"
  for container in "${container_list[@]}"; do
    echo "/$container mem_limit=$(docker inspect -f '{{.HostConfig.Memory}}' "$container") image=$(docker inspect -f '{{.Config.Image}}' "$container")"
  done
} > "$DATA/params.txt"
cp "$0" "$DATA/run.sh"

"$PY" telemetry/collector.py \
  --redis-url "redis://:$PASSWORD@127.0.0.1:${REDIS_PORT:-6379}/0" \
  --extra-redis "server-redis-3629=redis://:$PASSWORD@127.0.0.1:${REDIS3629_PORT:-6381}/0" \
  --extra-redis "server-redis-396=redis://:$PASSWORD@127.0.0.1:${REDIS396_PORT:-6382}/0" \
  --containers "$CONTAINERS" --out "$DATA/metrics.csv" > "$DATA/logs/collector.log" 2>&1 &
samplers+=($!)
sleep 15

log "1) 风暴 A：200 ev/s × $STORM_A"
"$PY" loadgen/event_storm.py --servers "$SERVERS" --rate 200 --payload-kb 3.5 --duration "$STORM_A" \
  --out "$DATA/storm_a_200.csv" > "$DATA/logs/storm_a.log" 2>&1 || log "警告：风暴 A 以状态 $? 退出"
log "停压 90s，看 Redis 回落"
sleep 90

log "2) 风暴 B：1000 ev/s × $STORM_B"
"$PY" loadgen/event_storm.py --servers "$SERVERS" --rate 1000 --payload-kb 3.5 --duration "$STORM_B" \
  --out "$DATA/storm_b_1000.csv" > "$DATA/logs/storm_b.log" 2>&1 || log "警告：风暴 B 以状态 $? 退出"
log "3) 停压后观察 $TAIL"
sleep "$TAIL"
for pid in "${samplers[@]}"; do kill -TERM "$pid" 2>/dev/null || true; done
for pid in "${samplers[@]}"; do wait "$pid" 2>/dev/null || true; done
samplers=()

for phase in a_200 b_1000; do
  "$PY" telemetry/plot_report.py --metrics "$DATA/metrics.csv" --events "$DATA/storm_$phase.csv" \
    --churn /nonexistent --chaos /nonexistent --redis-restarts /nonexistent \
    --out "$DATA/report_storm_$phase.png" --title "$TITLE · storm $phase" > "$DATA/logs/report_storm_$phase.log" 2>&1 || true
done
# 两段风暴并成一张图的时间线（事件 CSV 首尾相接），x 轴仍以 collector 起点为 0
"$PY" - "$DATA" <<'PYEOF'
import sys
import pandas as pd

data = sys.argv[1]
frames = []
for phase in ("a_200", "b_1000"):
    frame = pd.read_csv(f"{data}/storm_{phase}.csv")
    frames.append(frame)
metrics = pd.read_csv(f"{data}/metrics.csv")
t0 = pd.to_datetime(metrics["ts"], utc=True).iloc[0]
for frame in frames:
    frame["elapsed_s"] = (pd.to_datetime(frame["ts"], utc=True) - t0).dt.total_seconds().round(1)
pd.concat(frames, ignore_index=True).to_csv(f"{data}/event_storm.csv", index=False)
PYEOF
"$PY" telemetry/plot_report.py --metrics "$DATA/metrics.csv" --events "$DATA/event_storm.csv" \
  --churn /nonexistent --chaos /nonexistent --redis-restarts /nonexistent \
  --out "$DATA/report.png" --title "$TITLE" > "$DATA/logs/report.log" 2>&1 || log "警告：出图失败"
log "完成：报告在 $DATA/report.png"
