#!/usr/bin/env bash
# 组合乙（阶段 1B）一键编排：三组“Server + 自带 Redis”同场，各用独立的 Redis 实例。
#
#   B  server-redis       3.6.8  + prefect-redis 0.2.11   宿主机 4201，redis       6379
#   F  server-redis-3629  3.6.29 + prefect-redis 0.2.11   宿主机 4204，redis-3629  6381
#   E  server-redis-396   3.9.6  + prefect-redis 0.3.2    宿主机 4205，redis-396   6382
#
# 需要先：make build-ab && REDIS_APPENDONLY=yes MEM_LIMIT=512m make up-redis-ab
#
#   1) 调度压测  3000 个 Deployment × 30 分钟：RSS 走不走平、Docket 键数稳态
#   2) 风暴 A    200 ev/s × 6 分钟：第 3 分钟把三个 Redis 各停 15 秒（断连演练，AOF 开着，数据还在）
#   3) 风暴 B    1000 ev/s × 5 分钟：过载下 Redis 写满 / 拒写，停压后观察 3 分钟自愈
#   4) 风暴 C    200 ev/s × 4 分钟：第 1 分钟强杀 B、第 3 分钟强杀 E（SIGKILL，观察孤儿消费组与 XLEN 回落）
#
# 用法：DATA=data/redis-ab-512m make run-redis-ab        （可用 DURATION / STORM_* / REDIS_DOWN 覆盖各阶段）
set -euo pipefail

cd "$(dirname "$0")/.."
PY=.venv/bin/python
DATA="${DATA:-data/redis-ab-512m}"
DURATION="${DURATION:-30m}"
DEPLOYMENTS="${DEPLOYMENTS:-3000}"
STORM_A="${STORM_A:-6m}"
STORM_B="${STORM_B:-5m}"
STORM_C="${STORM_C:-4m}"
REDIS_DOWN="${REDIS_DOWN:-15}"
PASSWORD="${REDIS_PASSWORD:-lab_redis_pwd}"
SERVERS="redis=http://127.0.0.1:${REDIS_STACK_PORT:-4201},redis3629=http://127.0.0.1:${REDIS3629_STACK_PORT:-4204},redis396=http://127.0.0.1:${REDIS396_STACK_PORT:-4205}"
CONTAINERS="server-redis,server-redis-3629,server-redis-396,prefect-368-redis8-lab-postgres-1"
PG_CONTAINER="prefect-368-redis8-lab-postgres-1"
REDIS_CONTAINER="${REDIS_CONTAINER:-prefect-368-redis8-lab-redis-1}"   # 主 Redis 的容器名（compose 生成）
B_HEALTH="http://127.0.0.1:${REDIS_STACK_PORT:-4201}/api/health"
E_HEALTH="http://127.0.0.1:${REDIS396_STACK_PORT:-4205}/api/health"
TITLE="Prefect upgrade with Redis (combo B): 3.6.8 + prefect-redis 0.2.11 (B) vs 3.6.29 + 0.2.11 (F) vs 3.9.6 + 0.3.2 (E)"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --data) DATA="$2"; shift 2 ;;
    -h|--help) sed -n '2,18p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) echo "未知参数: $1" >&2; exit 1 ;;
  esac
done

log() { echo "[run-redis-ab] $(date -u +%FT%TZ) $*"; }
samplers=()   # collector 和 PG 采样：一直跑到最后
helpers=()    # 某一阶段专属的后台任务（Redis 停机、强杀）：阶段结束就等它跑完
stop_all() { for pid in "${samplers[@]}" "${helpers[@]}"; do kill -TERM "$pid" 2>/dev/null || true; done; }
trap stop_all EXIT

IFS=',' read -r -a container_list <<< "$CONTAINERS"
for container in "${container_list[@]}"; do
  docker inspect -f '{{.State.Running}}' "$container" 2>/dev/null | grep -q true \
    || { echo "容器 $container 不存在或未运行，请先执行 make up-redis-ab" >&2; exit 1; }
done
# /api/health 不查库：等到每个 Server 真的能读 deployment 表再开压
for target in ${SERVERS//,/ }; do
  url="${target#*=}/api/deployments/count"
  until curl -s --noproxy '*' -m 5 -o /dev/null -w '%{http_code}' -X POST -H 'content-type: application/json' -d '{}' "$url" 2>/dev/null | grep -q 200; do
    (( SECONDS < 120 )) || { echo "$url 在 120s 内没有就绪，先执行 make down && make up-redis-ab" >&2; exit 1; }
    sleep 2
  done
done

rm -rf "$DATA" && mkdir -p "$DATA/logs"
{
  echo "date_utc=$(date -u +%FT%TZ)"
  echo "servers=$SERVERS"
  echo "churn: --deployments $DEPLOYMENTS --create-concurrency 10 --duration $DURATION"
  echo "storm A: 200 ev/s x $STORM_A (Redis down ${REDIS_DOWN}s at minute 3); storm B: 1000 ev/s x $STORM_B; storm C: 200 ev/s x $STORM_C (SIGKILL B at 1m, E at 3m)"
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
"$PY" telemetry/pg_stats.py sample --psql "docker exec -i $PG_CONTAINER psql -U prefect -d postgres" \
  --interval 5 --out "$DATA/pg_stats.csv" > "$DATA/logs/pg_stats.log" 2>&1 &
samplers+=($!)
sleep 15

log "1) 调度压测：$DEPLOYMENTS 个 Deployment × $DURATION"
"$PY" loadgen/deployment_churn.py --servers "$SERVERS" --deployments "$DEPLOYMENTS" \
  --create-concurrency 10 --duration "$DURATION" --out "$DATA/deployment_churn.csv" > "$DATA/logs/churn.log" 2>&1 \
  || log "警告：deployment_churn 以状态 $? 退出"

log "2) 风暴 A：200 ev/s × $STORM_A，第 3 分钟 Redis 停 ${REDIS_DOWN}s"
./loadgen/redis_restart.sh --first-delay 180 --down "$REDIS_DOWN" --password "$PASSWORD" \
  --out "$DATA/redis_restarts.csv" "$REDIS_CONTAINER" redis-3629 redis-396 > "$DATA/logs/redis_restart.log" 2>&1 &
helpers+=($!)
"$PY" loadgen/event_storm.py --servers "$SERVERS" --rate 200 --payload-kb 3.5 --duration "$STORM_A" \
  --out "$DATA/storm_a_200.csv" > "$DATA/logs/storm_a.log" 2>&1 || log "警告：风暴 A 以状态 $? 退出"
for pid in "${helpers[@]}"; do wait "$pid" 2>/dev/null || true; done
helpers=()

log "3) 风暴 B：1000 ev/s × $STORM_B，停压后观察 3 分钟"
"$PY" loadgen/event_storm.py --servers "$SERVERS" --rate 1000 --payload-kb 3.5 --duration "$STORM_B" \
  --out "$DATA/storm_b_1000.csv" > "$DATA/logs/storm_b.log" 2>&1 || log "警告：风暴 B 以状态 $? 退出"
sleep 180

log "4) 风暴 C：200 ev/s × $STORM_C，强杀 B（第 1 分钟）和 E（第 3 分钟）"
./loadgen/chaos_kill.sh --container server-redis --url "$B_HEALTH" \
  --first-delay 60 --count 1 --out "$DATA/chaos_b.csv" > "$DATA/logs/chaos_b.log" 2>&1 &
helpers+=($!)
./loadgen/chaos_kill.sh --container server-redis-396 --url "$E_HEALTH" \
  --first-delay 180 --count 1 --out "$DATA/chaos_e.csv" > "$DATA/logs/chaos_e.log" 2>&1 &
helpers+=($!)
"$PY" loadgen/event_storm.py --servers "$SERVERS" --rate 200 --payload-kb 3.5 --duration "$STORM_C" \
  --out "$DATA/storm_c_200.csv" > "$DATA/logs/storm_c.log" 2>&1 || log "警告：风暴 C 以状态 $? 退出"
for pid in "${helpers[@]}"; do wait "$pid" 2>/dev/null || true; done
helpers=()
# plot_report 一次只认一份强杀时间线：把两份并起来（去掉第二份的表头）
{ cat "$DATA/chaos_b.csv"; tail -n +2 "$DATA/chaos_e.csv"; } > "$DATA/chaos_kills.csv"

log "压测结束，再采 150s"
sleep 150
for pid in "${samplers[@]}"; do kill -TERM "$pid" 2>/dev/null || true; done
for pid in "${samplers[@]}"; do wait "$pid" 2>/dev/null || true; done
samplers=()
log "采集结束"
for container in server-redis server-redis-3629 server-redis-396; do
  docker logs "$container" > "$DATA/logs/$container.log" 2>&1 || true
done

"$PY" telemetry/plot_report.py --metrics "$DATA/metrics.csv" --events "$DATA/storm_a_200.csv" \
  --churn "$DATA/deployment_churn.csv" --chaos "$DATA/chaos_kills.csv" --redis-restarts "$DATA/redis_restarts.csv" \
  --out "$DATA/report.png" --title "$TITLE" > "$DATA/logs/report.log" 2>&1 || log "警告：出图失败，见 $DATA/logs/report.log"
# 三段风暴各出一张图，时间轴都以 collector 起点为 0
for phase in a_200 b_1000 c_200; do
  "$PY" telemetry/plot_report.py --metrics "$DATA/metrics.csv" --events "$DATA/storm_$phase.csv" \
    --churn /nonexistent --chaos /nonexistent --redis-restarts "$DATA/redis_restarts.csv" \
    --out "$DATA/report_storm_$phase.png" --title "$TITLE · storm $phase" > "$DATA/logs/report_storm_$phase.log" 2>&1 || true
done
log "完成：报告在 $DATA/report.png"
