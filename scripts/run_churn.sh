#!/usr/bin/env bash
# 调度压测（场景 2）的一键编排：采集 + PostgreSQL 采样 + deployment_churn + 出图，
# 各进程的完整输出和本轮参数都落到数据目录，归档时不丢上下文。
#
#     scripts/run_churn.sh --data data/churn-ab-512m \
#         --servers mem=http://127.0.0.1:4200,redis=http://127.0.0.1:4201 \
#         --containers server-mem,server-redis,postgres \
#         --duration 30m --deployments 3000 --create-concurrency 10 --title "..."
#
# 栈要先起好（make up / make up-ab）。压测结束后再采 --tail 秒（默认 90s）看曲线是否回落，
# 然后出图。Ctrl+C 会连同后台的采集进程一起停掉。
#
# 组合甲（4 组同场）的默认写法见 make run-ab。
set -euo pipefail

cd "$(dirname "$0")/.."
PY=.venv/bin/python
DATA=""
SERVERS="mem=http://127.0.0.1:4200,redis=http://127.0.0.1:4201"
CONTAINERS="server-mem,server-redis"
REDIS_URL="redis://:lab_redis_pwd@127.0.0.1:6379/0"
NO_REDIS=0
NO_PG=0
PG_CONTAINER="prefect-368-redis8-lab-postgres-1"
DEPLOYMENTS=3000
CREATE_CONCURRENCY=10
DURATION="30m"
TAIL=90
TITLE=""
EXTRA_CHURN_ARGS=""

usage() { sed -n '2,15p' "$0" | sed 's/^# \{0,1\}//'; exit "${1:-0}"; }

while [[ $# -gt 0 ]]; do
  case "$1" in
    --data)                DATA="$2"; shift 2 ;;
    --servers)             SERVERS="$2"; shift 2 ;;
    --containers)          CONTAINERS="$2"; shift 2 ;;
    --redis-url)           REDIS_URL="$2"; shift 2 ;;
    --no-redis)            NO_REDIS=1; shift ;;
    --no-pg)               NO_PG=1; shift ;;
    --pg-container)        PG_CONTAINER="$2"; shift 2 ;;
    --deployments)         DEPLOYMENTS="$2"; shift 2 ;;
    --create-concurrency)  CREATE_CONCURRENCY="$2"; shift 2 ;;
    --duration)            DURATION="$2"; shift 2 ;;
    --tail)                TAIL="$2"; shift 2 ;;
    --title)               TITLE="$2"; shift 2 ;;
    -h|--help)             usage 0 ;;
    *) echo "未知参数: $1" >&2; usage 1 ;;
  esac
done

[ -n "$DATA" ] || { echo "需要 --data <数据目录>" >&2; exit 1; }
[ -x "$PY" ] || { echo "缺少宿主机虚拟环境，请先执行 make venv" >&2; exit 1; }
IFS=',' read -r -a container_list <<< "$CONTAINERS"
for container in "${container_list[@]}"; do
  docker inspect -f '{{.State.Running}}' "$container" 2>/dev/null | grep -q true \
    || { echo "容器 $container 不存在或未运行，请先起栈" >&2; exit 1; }
done

# /api/health 通了不代表库已经迁完：等到每个 Server 真的能查 deployment 表再开压（最多等 120s）
deadline=$(( $(date +%s) + 120 ))
for target in ${SERVERS//,/ }; do
  url="${target#*=}/api/deployments/count"
  until curl -s --noproxy '*' -m 5 -o /dev/null -w '%{http_code}' -X POST -H 'content-type: application/json' -d '{}' "$url" 2>/dev/null | grep -q 200; do
    (( $(date +%s) < deadline )) || { echo "$url 在 120s 内没有就绪（库还没建好或迁移没完成），先执行 make down && make up" >&2; exit 1; }
    sleep 2
  done
done

mkdir -p "$DATA/logs"
stamp() { date -u +%FT%TZ; }
log() { echo "[run] $(stamp) $*"; }
background=()
shutdown() {
  for pid in "${background[@]:-}"; do kill -TERM "$pid" 2>/dev/null || true; done
}
trap shutdown EXIT

{
  echo "date_utc=$(stamp)"
  echo "servers=$SERVERS"
  echo "containers=$CONTAINERS no_redis=$NO_REDIS"
  echo "CHURN_ARGS=--deployments $DEPLOYMENTS --create-concurrency $CREATE_CONCURRENCY --duration $DURATION $EXTRA_CHURN_ARGS"
  for container in "${container_list[@]}"; do
    echo "/$container mem_limit=$(docker inspect -f '{{.HostConfig.Memory}}' "$container") image=$(docker inspect -f '{{.Config.Image}}' "$container")"
  done
} > "$DATA/params.txt"
cp "$0" "$DATA/run.sh"

log "开始：$DATA"
redis_args=()
if (( NO_REDIS )); then redis_args=(--no-redis); else redis_args=(--redis-url "$REDIS_URL"); fi
"$PY" telemetry/collector.py "${redis_args[@]}" --containers "$CONTAINERS" --out "$DATA/metrics.csv" \
  > "$DATA/logs/collector.log" 2>&1 &
background+=($!)
if (( ! NO_PG )); then
  "$PY" telemetry/pg_stats.py sample --psql "docker exec -i $PG_CONTAINER psql -U prefect -d postgres" \
    --interval 5 --out "$DATA/pg_stats.csv" > "$DATA/logs/pg_stats.log" 2>&1 &
  background+=($!)
fi
sleep 15

log "开始压测：$SERVERS"
"$PY" loadgen/deployment_churn.py --servers "$SERVERS" --deployments "$DEPLOYMENTS" \
  --create-concurrency "$CREATE_CONCURRENCY" --duration "$DURATION" $EXTRA_CHURN_ARGS \
  --out "$DATA/deployment_churn.csv" > "$DATA/logs/churn.log" 2>&1 \
  || log "警告：deployment_churn 以状态 $? 退出"
log "压测结束，再采 ${TAIL}s"
sleep "$TAIL"
shutdown
for pid in "${background[@]}"; do wait "$pid" 2>/dev/null || true; done
background=()
log "采集结束"

title_args=()
[ -n "$TITLE" ] && title_args=(--title "$TITLE")
"$PY" telemetry/plot_report.py --metrics "$DATA/metrics.csv" --events /nonexistent \
  --churn "$DATA/deployment_churn.csv" --chaos /nonexistent --out "$DATA/report.png" "${title_args[@]}" \
  > "$DATA/logs/report.log" 2>&1 || log "警告：出图失败，见 $DATA/logs/report.log"
log "完成：报告在 $DATA/report.png，摘要在 $DATA/report.txt"
