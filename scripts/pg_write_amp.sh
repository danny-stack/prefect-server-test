#!/usr/bin/env bash
# 阶段 1C：单个 Server 版本在自己的 PostgreSQL 实例上的写放大 / 事务 / 膨胀。
# 同一份标准负载依次在每个版本上跑一遍，前后各采一份 PG 统计快照做差（见 telemetry/pg_stats.py）。
#
#     scripts/pg_write_amp.sh 368  prefect-368-redis8-lab/prefect:3.6.8-redis0.2.11 4310 5440
#     scripts/pg_write_amp.sh 3629 prefecthq/prefect:3.6.29-python3.12                4311 5441
#     scripts/pg_write_amp.sh 396  prefecthq/prefect:3.9.6-python3.12                 4312 5442
#
# 参数：<TAG> <SERVER_IMAGE> [SERVER_PORT] [PG_PORT] [输出目录，默认 data/pg-write-amp-<TAG>]
# 负载（可用 STORM_ARGS / CHURN_ARGS / DURATION 覆盖）：先注册 3000 个 Deployment 并预热 60s，
# 快照 A 之后跑 DURATION（默认 15m）的调度压测 + 50 ev/s 的事件风暴，再采快照 B、做差、清场。
# 三个版本各用独立的项目、PG 和端口，可以同时跑。
set -euo pipefail

cd "$(dirname "$0")/.."
PY=.venv/bin/python
TAG="$1"
IMAGE="$2"
PORT="${3:-4300}"
PGPORT="${4:-5432}"
OUT="${5:-data/pg-write-amp-$TAG}"
DURATION="${DURATION:-15m}"
DEPLOYMENTS="${DEPLOYMENTS:-3000}"
CHURN_ARGS="${CHURN_ARGS:-}"
STORM_ARGS="${STORM_ARGS:-}"
COMPOSE=(docker compose -f docker/compose.single.yml -p "prefect-single-$TAG")
PSQL="docker exec -i pg-single-$TAG psql -U prefect -d prefect"
SERVER="server-single-$TAG"
export SERVER_TAG="$TAG" SERVER_IMAGE="$IMAGE" SERVER_PORT="$PORT" PG_PORT="$PGPORT"

log() { echo "[pg-write-amp $TAG] $(date -u +%FT%TZ) $*"; }
background=()
shutdown() { for pid in "${background[@]:-}"; do kill -TERM "$pid" 2>/dev/null || true; done; }
trap shutdown EXIT

mkdir -p "$OUT/logs"
{
  echo "date_utc=$(date -u +%FT%TZ)"
  echo "image=$IMAGE mem_limit=${MEM_LIMIT:-768m} deployments=$DEPLOYMENTS duration=$DURATION"
  echo "CHURN_ARGS=$CHURN_ARGS STORM_ARGS=$STORM_ARGS"
} > "$OUT/params.txt"

log "起栈：$IMAGE（宿主机 $PORT，PG $PGPORT）"
"${COMPOSE[@]}" down -v --remove-orphans >/dev/null 2>&1 || true
"${COMPOSE[@]}" up -d --wait > "$OUT/logs/up.log" 2>&1
$PSQL -X -q -c "create extension if not exists pg_stat_statements" >/dev/null
# /api/health 不查库：等到 Server 真的能读 deployment 表（空库上首次启动要先跑完建表）再开压
until curl -s --noproxy '*' -m 5 -o /dev/null -w '%{http_code}' -X POST -H 'content-type: application/json' -d '{}' \
    "http://127.0.0.1:$PORT/api/deployments/count" 2>/dev/null | grep -q 200; do
  (( SECONDS < 300 )) || { echo "Server 在 300s 内没有就绪" >&2; exit 1; }
  sleep 2
done

# CHURN_ARGS / STORM_ARGS 是追加给压测器的额外参数（不加引号，按词拆开；同名参数以追加的为准）
log "注册 $DEPLOYMENTS 个 Deployment 并预热 60s"
"$PY" loadgen/deployment_churn.py --servers "v=http://127.0.0.1:$PORT" --deployments "$DEPLOYMENTS" \
  --create-concurrency 12 --duration 60s --out "$OUT/warmup.csv" ${CHURN_ARGS:+$CHURN_ARGS} > "$OUT/logs/warmup.log" 2>&1

# deployment_churn.py 每次启动都会先把全部 Deployment 重新 upsert 一遍才开始计时，而这次 upsert 会删掉
# 所有已排期的未来 Run（实测耗时 7～13 分钟、WAL 1 GB 以上）。所以先把它起起来，等日志里出现“注册耗时”
# 再采快照 A：否则测量窗口里会混进“重注册 + Scheduler 补排”，各版本窗口长短不一（实测 22.6 / 24.9 /
# 28.3 分钟），也和只跑 DURATION 的 collector / pg_sample / 事件风暴对不上。
"$PY" loadgen/deployment_churn.py --servers "v=http://127.0.0.1:$PORT" --deployments "$DEPLOYMENTS" \
  --create-concurrency 12 --duration "$DURATION" --out "$OUT/churn.csv" ${CHURN_ARGS:+$CHURN_ARGS} > "$OUT/logs/churn.log" 2>&1 &
churn=$!
background+=("$churn")
log "等 deployment_churn 把 $DEPLOYMENTS 个 Deployment 重新注册完（这一段不计入测量窗口）"
until grep -q '注册耗时' "$OUT/logs/churn.log" 2>/dev/null; do
  kill -0 "$churn" 2>/dev/null || { echo "deployment_churn 在注册完成前就退出了，见 $OUT/logs/churn.log" >&2; exit 1; }
  (( SECONDS < 5400 )) || { echo "deployment_churn 在 90 分钟内没有完成注册" >&2; exit 1; }
  sleep 1
done
if grep -qE '失败 [1-9]' "$OUT/logs/churn.log"; then log "警告：有 Deployment 注册失败，见 logs/churn.log"; fi

"$PY" telemetry/pg_stats.py snapshot --psql "$PSQL" --label "$TAG" --reset --out "$OUT/before.json"
log "标准负载开始：调度压测 + 事件风暴，持续 $DURATION"
"$PY" telemetry/collector.py --no-redis --containers "$SERVER,pg-single-$TAG" --out "$OUT/metrics.csv" \
  --duration "$DURATION" --quiet > "$OUT/logs/collector.log" 2>&1 &
background+=($!)
"$PY" telemetry/pg_stats.py sample --psql "$PSQL" --interval 5 --duration "$DURATION" --quiet \
  --out "$OUT/pg_sample.csv" > "$OUT/logs/pg_sample.log" 2>&1 &
background+=($!)
"$PY" loadgen/event_storm.py --servers "v=http://127.0.0.1:$PORT" --rate 50 --payload-kb 1 \
  --duration "$DURATION" --ws-clients 2 --out "$OUT/storm.csv" ${STORM_ARGS:+$STORM_ARGS} > "$OUT/logs/storm.log" 2>&1 &
background+=($!)
storm=${background[-1]}
wait "$churn" || log "警告：deployment_churn 以状态 $? 退出"
wait "$storm" || log "警告：event_storm 以状态 $? 退出"
for pid in "${background[@]}"; do wait "$pid" 2>/dev/null || true; done
background=()

"$PY" telemetry/pg_stats.py snapshot --psql "$PSQL" --label "$TAG" --out "$OUT/after.json"
# 快照里只有计数器没有行数：补一份关键表的实际行数，用来核对“Server 确认接收的事件数”和“真正落库的行数”
$PSQL -X -q -A -t -F ' ' -c "select 'flow_run', count(*) from flow_run union all select 'flow_run_state', count(*) from flow_run_state \
union all select 'events', count(*) from events union all select 'event_resources', count(*) from event_resources \
union all select 'deployment', count(*) from deployment union all select 'deployment_schedule', count(*) from deployment_schedule \
union all select 'worker', count(*) from worker" > "$OUT/row_counts.txt" 2>&1 || true
"$PY" telemetry/pg_stats.py diff "$OUT/before.json" "$OUT/after.json" --out "$OUT/pg_delta.csv" > "$OUT/pg_delta.txt"
"$PY" telemetry/plot_report.py --metrics "$OUT/metrics.csv" --events "$OUT/storm.csv" --churn "$OUT/churn.csv" \
  --chaos /nonexistent --out "$OUT/report.png" --title "PG write amplification: $IMAGE" > "$OUT/logs/report.log" 2>&1 || true
# 清场前留一份 Server / PG 的容器日志：心跳失败、死锁这类异常只能在这里找到原因
"${COMPOSE[@]}" logs --no-color --no-log-prefix > "$OUT/logs/containers.log" 2>&1 || true
"${COMPOSE[@]}" down -v --remove-orphans >/dev/null 2>&1
log "完成：$OUT/pg_delta.txt"
sed -n '1,22p' "$OUT/pg_delta.txt" | cut -c1-200
