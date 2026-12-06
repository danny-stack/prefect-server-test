#!/usr/bin/env bash
# PG-4：回退与备份恢复 RTO。
#
#   0) 准备：快照升级到 3.9.6，并用 3.9.6 的 Server + Worker + REST 写入一批新数据；
#   1) 不改 schema，直接把 Server 镜像降回 3.6.8 启动（分别看自动迁移开 / 关两种情况），能起来的话做一次冒烟；
#   2) 用 3.9.6 执行 prefect server database downgrade 回退到 3.6.8 的 revision，再看 3.6.8 能不能在它上面起来；
#   3) 生产回滚演练：停服务 → 踢连接 → 删库重建 → pg_restore -j 4 → 拉起 3.6.8，逐步计时得到端到端 RTO。
#      “停服务”停的是演练前先拉起来的那个 3.9.6 服务（迁移已完成，所以不再自动迁移）。
set -Eeuo pipefail

source "$(dirname "$0")/lib.sh"
# 失败时打印是哪一行、哪条命令，免得被 set -e 静默掐掉
trap 'echo "[mig] ${BASH_SOURCE[0]##/*} 第 $LINENO 行失败：$BASH_COMMAND" >&2' ERR
experiment_dir pg4
up_postgres
stop_servers
[ -s "$SNAPSHOT" ] || { echo "缺少快照 $SNAPSHOT，请先执行 pg_migration/seed.sh" >&2; exit 1; }
SUMMARY="$OUT/pg4_summary.txt"
BASE_REV=9e83011d1f2a   # 3.6.8 的 head
NEW_PORT="${SERVER_396_PORT:-4303}"
OLD_PORT="${SERVER_368_PORT:-4301}"
DB=mig_pg4
note() { echo "$*" | tee -a "$SUMMARY"; }
: > "$SUMMARY"

# ---------------------------------------------------------------- 0) 升级并写入新数据
log "0) 升级到 3.9.6，再写入一批新数据"
restore_db "$DB"
migrate server-396 "$DB" upgrade || { note "准备阶段：升级失败"; key_errors "$OUT/logs/upgrade_upgrade.log" 8 | sed 's/^/    /' | tee -a "$SUMMARY"; exit 1; }
server=$(run_server server-396 "$DB" PREFECT_SERVER_DATABASE_MIGRATE_ON_START=false)
wait_ready "$server" 120 || { note "准备阶段：3.9.6 Server 没起来"; exit 1; }
api=$(server_url "$server")
docker rm -f mig-worker-396 >/dev/null 2>&1 || true
mig run -d --no-deps --name mig-worker-396 -e PREFECT_API_URL="$api" client-396 \
  prefect worker start --pool mig-pool --type process --name w396 --limit 3 >/dev/null
sleep 8
"$PY" "$REPO_ROOT/loadgen/event_storm.py" --servers "mem=http://127.0.0.1:$NEW_PORT" --rate 100 --payload-kb 1 \
  --duration 60s --ws-clients 1 --out "$OUT/storm_after_upgrade.csv" > "$OUT/logs/storm_after_upgrade.log" 2>&1 &
storm=$!
mig run --rm --no-deps -e PREFECT_API_URL="$api" client-396 \
  python /lab/clients/rest_noise.py --runs 30 > "$OUT/logs/noise_after_upgrade.log" 2>&1 || true
wait "$storm" || true
note "准备：升级到 $(alembic_rev "$DB") 后由 3.9.6 写入：$(grep -E '终态分布' "$OUT/logs/noise_after_upgrade.log" | cut -c1-120 || true)；$(grep -E '^mem ' "$OUT/logs/storm_after_upgrade.log" | sed -n '1p' | cut -c1-120 || true)"
note "      log 表里 worker_id 非空的行数：$(psql "$DB" "select count(*) from log where worker_id is not null")；库体积 $(psql "$DB" "select pg_size_pretty(pg_database_size('$DB'))")"
docker logs mig-worker-396 > "$OUT/logs/worker_396_after_upgrade.log" 2>&1 || true
docker rm -f mig-worker-396 "$server" >/dev/null 2>&1 || true
note ""

# ---------------------------------------------------------------- 1) 镜像直接降回 3.6.8
probe_old_server() {  # probe_old_server <标题> <额外环境变量...>
  local title="$1" container healthy=0 t0 log_file state
  shift
  log "$title"
  log_file="$OUT/logs/rollback_${title// /_}.log"
  t0=$(now)
  container=$(run_server server-368 "$DB" "$@")
  for _ in $(seq 1 40); do
    wait_ready "$container" 1 2>/dev/null && { healthy=1; break; }
    [[ "$(docker inspect -f '{{.State.Running}}' "$container" 2>/dev/null)" == true ]] || break
    sleep 1
  done
  docker logs "$container" > "$log_file" 2>&1 || true
  state=$(docker inspect -f '{{.State.Status}} exit={{.State.ExitCode}}' "$container")
  record "$title：从启动到就绪或退出" "$t0" "$(now)"
  if [[ $healthy == 1 ]]; then
    note "$title：容器 $state，能查库（POST /api/deployments/count 200），/api/health $(health_in "$container")，alembic $(alembic_rev "$DB")"
  else
    note "$title：容器 $state，/api/health 不通，alembic $(alembic_rev "$DB")"
  fi
  { key_errors "$log_file" 6 || true; } | sed 's/^/    /' | tee -a "$SUMMARY"
  { grep -E "^ERROR:|Can't locate|Application startup" "$log_file" || true; } | cut -c1-260 | sed -n '1,4p' | sed 's/^/    /' | tee -a "$SUMMARY"
  if [[ $healthy == 1 ]]; then
    # 老镜像能不能用新 schema 干活：注册 5 个 Deployment、心跳 20 秒
    lines_before=$(docker logs "$container" 2>&1 | wc -l)
    if "$PY" "$REPO_ROOT/loadgen/deployment_churn.py" --servers "mem=http://127.0.0.1:$OLD_PORT" --deployments 5 \
        --create-concurrency 2 --duration 20s --out "$OUT/churn_on_new_schema.csv" > "$OUT/logs/churn_on_new_schema.log" 2>&1; then
      note "    3.6.8 在新 schema 上的冒烟（注册 5 个 Deployment + 心跳 20s）：$(grep -E '^  mem:' "$OUT/logs/churn_on_new_schema.log" | sed -n '1p' | cut -c1-160)"
    else
      note "    3.6.8 在新 schema 上的冒烟失败：$(grep -E 'Error|HTTP|Traceback|失败' "$OUT/logs/churn_on_new_schema.log" | sed -n '1,2p' | cut -c1-200 | tr '\n' ' ')"
    fi
    # 冒烟期间的 Server 日志（只看冒烟开始之后新增的部分）
    docker logs "$container" > "$log_file" 2>&1 || true
    tail -n +"$((lines_before + 1))" "$log_file" > "$log_file.smoke"
    note "    冒烟期间 3.6.8 Server 日志里的报错：$(grep -c -E 'Traceback|ERROR|ValidationError|ProgrammingError' "$log_file.smoke" || true) 行"
    { grep -E -A3 "Traceback|ERROR|ValidationError|ProgrammingError" "$log_file.smoke" || true; } | cut -c1-220 | sed -n '1,12p' | sed 's/^/      /' | tee -a "$SUMMARY"
  fi
  docker rm -f "$container" >/dev/null 2>&1 || true
}
probe_old_server "1a 直降镜像 3.6.8（启动时自动迁移开着）"
probe_old_server "1b 直降镜像 3.6.8（关掉启动时自动迁移）" PREFECT_SERVER_DATABASE_MIGRATE_ON_START=false
note ""

# ---------------------------------------------------------------- 2) downgrade
log "2) 3.9.6 执行 prefect server database downgrade -y -r $BASE_REV"
before=$(alembic_rev "$DB")
if migrate server-396 "$DB" downgrade -- prefect server database downgrade -y -r "$BASE_REV"; then
  note "2) downgrade 成功：alembic $before -> $(alembic_rev "$DB")，耗时 $(timing_of "downgrade (")s；log 表还有 worker_id 列 $(psql "$DB" "select count(*) from information_schema.columns where table_name = 'log' and column_name = 'worker_id'") 个"
else
  note "2) downgrade 失败：alembic 停在 $(alembic_rev "$DB")（之前 $before），耗时 $(timing_of "downgrade (")s；日志："
fi
{ grep -E "Running downgrade|Error|ERROR|DETAIL|HINT|does not exist|NotImplementedError|cannot|Traceback|hint" "$OUT/logs/upgrade_downgrade.log" || true; } \
  | cut -c1-260 | sed -n '1,12p' | sed 's/^/    /' | tee -a "$SUMMARY"
if [[ "$(alembic_rev "$DB")" == "$BASE_REV" ]]; then
  container=$(run_server server-368 "$DB" PREFECT_SERVER_DATABASE_MIGRATE_ON_START=false)
  if wait_ready "$container" 120; then
    note "    回退后的库上 3.6.8 Server 启动成功并能查库（/api/health $(health_in "$container")）"
  else
    note "    3.6.8 Server 在回退后的库上启动失败，见 logs/verify_after_downgrade.log"
    docker logs "$container" > "$OUT/logs/verify_after_downgrade.log" 2>&1 || true
  fi
  docker rm -f "$container" >/dev/null 2>&1 || true
fi
note ""

# ---------------------------------------------------------------- 3) 备份恢复回滚演练
log "3) 回滚演练：停服务 → 踢连接 → 删库重建 → pg_restore -j 4 → 拉起 3.6.8"
restore_db "$DB"        # 回到 3.9.6 升级前的状态来演练没有意义，这里先造一个“升级后的库”再回滚
migrate server-396 "$DB" upgrade_for_drill || { note "演练准备：升级失败"; exit 1; }
# 生产上正在跑的那个 3.9.6 服务（迁移已经做完，所以不再自动迁移）
DB_URL=$(super_url "$DB") MIGRATE_ON_START=false mig up -d server-396 >/dev/null 2>&1
for container in $(mig ps -q server-396); do wait_ready "$container" 120; done
t_all=$(now)
t0=$(now)
mig rm -sf --stop server-368 server-396 server-396-b >/dev/null 2>&1 || true
t1=$(now)
kicked=$(psql postgres "select count(pg_terminate_backend(pid)) from pg_stat_activity where datname = '$DB' and pid <> pg_backend_pid()")
t2=$(now)
drop_db "$DB"
psql postgres "create database $DB" >/dev/null
t3=$(now)
restore_status=0
docker exec "$PG_CONTAINER" pg_restore -j 4 --no-owner -U prefect -d "$DB" "$SNAPSHOT_IN_CONTAINER" > "$OUT/logs/restore_drill.log" 2>&1 || restore_status=$?
t4=$(now)
container=$(run_server server-368 "$DB")   # 生产回滚就是用旧镜像的默认配置拉起（启动时自动迁移对 3.6.8 的库是空操作）
wait_ready "$container" 180
t5=$(now)
for step in "停服务|t_all|t1" "踢连接|t1|t2" "删库重建|t2|t3" "pg_restore -j 4|t3|t4" "拉起 3.6.8 到健康检查通过|t4|t5"; do
  IFS='|' read -r name a b <<< "$step"
  record "$name" "${!a}" "${!b}"
done
record "端到端 RTO" "$t_all" "$t5"
docker logs "$container" > "$OUT/logs/rollback_drill_server.log" 2>&1 || true
note "3) 回滚演练（逐步耗时，单位秒；踢连接踢掉了 $kicked 个会话）："
tail -n 6 "$OUT/timings.csv" | sed 's/^/    /' | tee -a "$SUMMARY"
note "    回滚后 alembic $(alembic_rev "$DB")；库体积 $(psql "$DB" "select pg_size_pretty(pg_database_size('$DB'))")；pg_restore 报错 $(grep -c 'pg_restore: error' "$OUT/logs/restore_drill.log" || true) 行；Server 日志报错行数 $(grep -c -E 'Traceback|ERROR' "$OUT/logs/rollback_drill_server.log" || true)；/api/health $(health_in "$container")"
docker rm -f "$container" >/dev/null 2>&1 || true
note ""

drop_db "$DB"
cat "$SUMMARY"
log "完成：$SUMMARY"
