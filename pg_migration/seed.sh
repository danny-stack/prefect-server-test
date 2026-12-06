#!/usr/bin/env bash
# 构造贴近生产的 3.6.8 脏库，并导出基线快照 snapshots/baseline_368.dump。
# PG-1 ～ PG-5 全部从这份快照克隆还原，所以只在本机跑一次（约 20 分钟）。
#
#     ./pg_migration/seed.sh                 # 默认：3000 个 Deployment 跑 15 分钟，事件风暴 500 ev/s 跑 10 分钟
#     CHURN_ARGS="--deployments 1000 --duration 5m" ./pg_migration/seed.sh
#     SEED_RESUME=1 ./pg_migration/seed.sh   # 压测阶段已经跑完、只失败在后面几步时，从“补灌”接着做，不重跑压测
#
# 脏库里有什么：
#   1. 调度压测：约 20 多万条 flow_run / flow_run_state，以及它们产生的 events；
#   2. 事件风暴 + SQL 补灌：把 events 补到上百万条。风暴是 Server 异步落库的，机器忙不过来时
#      broker 的订阅队列一满就丢（日志里是 "Subscription queue is full, dropping message"），
#      留在库里的可能远少于提交量，所以最后由 seed_bulk.sql 按真实行复制到目标行数；
#   3. 真实 3.6.8 Worker 执行的一批最小 Flow：真实形态的 task_run / task_run_state / log，
#      外加两个留在库里的存量 Deployment（legacy-minimal、legacy-nightly，供 PG-5 用）；
#   4. 用 SQL 把 task_run / task_run_state / log 补灌到几十万行。
# 最后把压测用的空壳 Deployment 的定时全部暂停，让快照“安静”，再停服、采统计、pg_dump。
set -euo pipefail

source "$(dirname "$0")/lib.sh"
experiment_dir seed
CHURN_ARGS="${CHURN_ARGS:---deployments 3000 --create-concurrency 24 --duration 15m}"
STORM_ARGS="${STORM_ARGS:---rate 500 --payload-kb 1 --duration 10m --ws-clients 2}"
FLOW_RUNS="${FLOW_RUNS:-150}"
TASK_RUNS="${TASK_RUNS:-300000}"
EVENTS="${EVENTS:-1000000}"
PORT="${SERVER_368_PORT:-4301}"

if [[ "${SEED_RESUME:-0}" == 1 ]]; then
  log "SEED_RESUME=1：库里有前面阶段的数据，跳过清场 / 注册 / Worker 执行 / 压测，从补灌接着做"
  up_postgres
  echo "alembic(head of 3.6.8)=$(alembic_rev prefect)" >> "$OUT/params.txt"
else
log "清场后起独立的 PostgreSQL 和 3.6.8 Server"
mig down --remove-orphans -v >/dev/null 2>&1 || true
up_postgres
mig up -d --wait server-368 > "$OUT/logs/server-368.log" 2>&1
wait_ready "$(mig ps -q server-368)" 180 || { echo "3.6.8 Server 没有就绪"; tail -30 "$OUT/logs/server-368.log"; exit 1; }
echo "alembic(head of 3.6.8)=$(alembic_rev prefect)" >> "$OUT/params.txt"

log "用 3.6.8 的真实 SDK 注册工作池和存量 Deployment"
mig run --rm --no-deps -e PREFECT_API_URL=http://server-368:4200/api client-368 \
  python /lab/clients/sdk_setup.py register > "$OUT/logs/sdk_register.log" 2>&1
grep -E "deployment" "$OUT/logs/sdk_register.log" || { echo "注册失败："; tail -20 "$OUT/logs/sdk_register.log"; exit 1; }

log "起真实 Worker，执行 $FLOW_RUNS 次最小 Flow"
docker rm -f mig-worker-368 >/dev/null 2>&1 || true
mig run -d --no-deps --name mig-worker-368 -e PREFECT_API_URL=http://server-368:4200/api client-368 \
  prefect worker start --pool mig-pool --type process --name w368 --limit 5 >/dev/null
sleep 8
mig run --rm --no-deps -e PREFECT_API_URL=http://server-368:4200/api client-368 \
  python /lab/clients/sdk_setup.py run --count "$FLOW_RUNS" > "$OUT/logs/sdk_run.log" 2>&1 || true
grep -E "最终状态分布|Traceback|Error" "$OUT/logs/sdk_run.log" | head -5
docker rm -f mig-worker-368 >/dev/null 2>&1 || true

log "调度压测：$CHURN_ARGS"
"$PY" "$REPO_ROOT/loadgen/deployment_churn.py" --servers "mem=http://127.0.0.1:$PORT" $CHURN_ARGS \
  --out "$OUT/churn.csv" > "$OUT/logs/churn.log" 2>&1 &
churn=$!
until grep -q '心跳一次' "$OUT/logs/churn.log" 2>/dev/null; do
  kill -0 "$churn" 2>/dev/null || break
  sleep 2
done
log "注册完成，心跳阶段开始；同时起事件风暴：$STORM_ARGS"
"$PY" "$REPO_ROOT/loadgen/event_storm.py" --servers "mem=http://127.0.0.1:$PORT" $STORM_ARGS \
  --out "$OUT/storm.csv" > "$OUT/logs/storm.log" 2>&1 &
storm=$!
wait "$churn" || log "警告：deployment_churn 以状态 $? 退出"
wait "$storm" || log "警告：event_storm 以状态 $? 退出"
fi

log "用 SQL 把 task_run / task_run_state / log 补到生产量级（task_run 目标 $TASK_RUNS 行），events 补到 $EVENTS 行"
t_bulk=$(now)
docker exec -i "$PG_CONTAINER" psql -X -q -v ON_ERROR_STOP=1 -U prefect -d prefect \
  -v task_runs="$TASK_RUNS" -v events="$EVENTS" < "$MIG_ROOT/seed_bulk.sql" > "$OUT/logs/bulk.log" 2>&1
record "seed_bulk.sql" "$t_bulk" "$(now)"

log "暂停压测用的空壳 Deployment 的定时，停掉 3.6.8 Server，采统计"
psql prefect "update deployment_schedule set active = false where deployment_id in (select id from deployment where name like 'lab-churn-%')" >/dev/null
mig stop server-368 >/dev/null 2>&1
"$PY" "$REPO_ROOT/telemetry/pg_stats.py" snapshot --psql "docker exec -i $PG_CONTAINER psql -U prefect -d prefect" \
  --label "3.6.8 dirty snapshot" --out "$OUT/snapshot_stats.json"
{
  echo "表行数与体积："
  psql prefect "select relname || ': ' || n_live_tup || ' 行, ' || pg_size_pretty(pg_total_relation_size(relid)) from pg_stat_user_tables order by pg_total_relation_size(relid) desc"
  echo; echo "存量 Deployment："
  psql prefect "select d.name || ' | work_pool=' || coalesce(wp.name, '-') || ' | paused=' || d.paused || ' | schedules_active=' || (select count(*) from deployment_schedule ds where ds.deployment_id = d.id and ds.active) from deployment d left join work_pool wp on wp.id = (select work_pool_id from work_queue wq where wq.id = d.work_queue_id) where d.name not like 'lab-churn-%' order by 1"
  echo; echo "alembic_version: $(alembic_rev prefect)"
  echo "库体积: $(psql prefect "select pg_size_pretty(pg_database_size('prefect'))")"
} > "$OUT/db_summary.txt"
cat "$OUT/db_summary.txt"

mkdir -p "$MIG_ROOT/snapshots"
log "导出快照 pg_dump -Fc -> $SNAPSHOT"
t0=$(now)
docker exec "$PG_CONTAINER" pg_dump -Fc -U prefect -f "$SNAPSHOT_IN_CONTAINER" prefect > "$OUT/logs/pg_dump.log" 2>&1
record "pg_dump -Fc baseline_368" "$t0" "$(now)"
ls -la "$SNAPSHOT"

log "完成：快照 $SNAPSHOT（$(du -h "$SNAPSHOT" | cut -f1)），统计见 $OUT/db_summary.txt"
