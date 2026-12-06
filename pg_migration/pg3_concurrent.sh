#!/usr/bin/env bash
# PG-3：多副本并发迁移与生产安全 SOP。
#
#   场景 1（复现坑）：快照还原后，两个 3.9.6 副本带着“启动时自动迁移”同时启动，
#                     restart=on-failure，观察 75 秒：竞态报错、重启次数、最后 alembic 停在哪、有没有留下 INVALID 索引
#                     （迁移里的索引几乎都是 CREATE INDEX CONCURRENTLY IF NOT EXISTS 建的，被另一个副本打断会留下 INVALID 索引）；
#   场景 2（验证 SOP）：停掉所有 Server → 单进程 prefect server database upgrade -y
#                     → 关掉启动时自动迁移 → 两个副本同时启动，核对 0 报错、健康检查通过。
#
# Server 日志里 uvicorn 的 INFO 行（"Application startup complete" 之类）被 Prefect 的日志配置压掉了，每次启动
# 只有一段 banner；所以“启动了几次”数 banner 行（Configure Prefect to communicate with the server with:），
# “失败了几次”数 "Application startup failed. Exiting."，重启次数看 docker inspect 的 RestartCount。
set -Eeuo pipefail

source "$(dirname "$0")/lib.sh"
# 失败时打印是哪一行、哪条命令，免得被 set -e 静默掐掉
trap 'echo "[mig] ${BASH_SOURCE[0]##/*} 第 $LINENO 行失败：$BASH_COMMAND" >&2' ERR
experiment_dir pg3
up_postgres
stop_servers
[ -s "$SNAPSHOT" ] || { echo "缺少快照 $SNAPSHOT，请先执行 pg_migration/seed.sh" >&2; exit 1; }
SUMMARY="$OUT/pg3_summary.txt"
: > "$SUMMARY"
note() { echo "$*" | tee -a "$SUMMARY"; }
replicas() { mig ps -a -q server-396 server-396-b 2>/dev/null || true; }
describe() { docker inspect -f '{{.State.Status}} restarts={{.RestartCount}} exit={{.State.ExitCode}}' "$1"; }
service_of() { docker inspect -f '{{index .Config.Labels "com.docker.compose.service"}}' "$1"; }
# 副本现在能不能查库（1 = 能，0 = 不能）
is_ready() {
  local ok=0
  wait_ready "$1" 5 2>/dev/null && ok=1
  echo "$ok"
}

# ---------------------------------------------------------------- 场景 1
restore_db mig_pg3_race
note "场景 1：两个 3.9.6 副本同时启动，启动时自动迁移开着（restart=on-failure）"
t0=$(now)
DB_URL=$(super_url mig_pg3_race) SERVER_RESTART=on-failure mig up -d server-396 server-396-b >/dev/null 2>&1
: > "$OUT/logs/race_timeline.log"
for _ in $(seq 1 25); do
  for container in $(replicas); do
    echo "$(date -u +%T) $(service_of "$container") $(describe "$container")" >> "$OUT/logs/race_timeline.log"
  done
  sleep 3
done
for container in $(replicas); do
  docker logs "$container" > "$OUT/logs/race_$(service_of "$container").log" 2>&1 || true
done
save_pg_log_window race "$t0"
note "  75 秒后的状态："
for container in $(replicas); do
  log_file="$OUT/logs/race_$(service_of "$container").log"
  note "    $(service_of "$container")：$(describe "$container")；日志里启动 $(grep -c 'Configure Prefect to communicate with the server' "$log_file" || true) 次、'Application startup failed. Exiting.' $(grep -c 'Application startup failed' "$log_file" || true) 次、Traceback $(grep -c 'Traceback (most recent call last)' "$log_file" || true) 个；现在能否查库：$(is_ready "$container")（1 = 能），/api/health $(health_in "$container")"
done
note "  重启次数随时间的变化（每 3 秒采样，只打印变化；格式：时间 服务 状态 restarts=N）："
{ awk '{ key = $3 " " $4; if (key != prev[$2]) { print; prev[$2] = key } }' "$OUT/logs/race_timeline.log" || true; } | sed 's/^/      /' | tee -a "$SUMMARY"
note "  alembic：$(alembic_rev mig_pg3_race)（3.9.6 的 head 是 eabe8d83132d，3.6.8 是 9e83011d1f2a）；INVALID 索引：$(invalid_indexes mig_pg3_race)"
note "  各副本日志里的报错（去重计数）："
{ cat "$OUT"/logs/race_server-396*.log | grep -o -E "(relation|type|constraint|index) \"[^\"]+\" (already exists|does not exist)|DuplicateTable|DuplicateObject|ProgrammingError|UndefinedTable|UndefinedColumn|DuplicateKey|DeadlockDetected|canceling statement due to (lock timeout|statement timeout)|database is not a valid migration|multiple updates on the alembic_version|Can't locate revision identified by '[0-9a-f]+'|sqlalchemy\.exc\.[A-Za-z]+|Application startup failed" || true; } \
  | sort | uniq -c | sort -rn | sed -n '1,12p' | sed 's/^/    /' | tee -a "$SUMMARY"
note "  PG 服务端日志里的死锁现场（谁在等谁、各自在跑什么）："
deadlock_details "$OUT/logs/postgres_race.log" mig_pg3_race 30 | sed 's/^/    /' | tee -a "$SUMMARY"
note "  第一条带 Traceback 的报错（节选，副本日志）："
{ grep -h -B2 -A14 "Traceback" "$OUT"/logs/race_server-396*.log || true; } | grep -v "^--$" | sed -n '1,22p' | cut -c1-230 | sed 's/^/    /' | tee -a "$SUMMARY"
stop_servers
note ""

# ---------------------------------------------------------------- 场景 2
restore_db mig_pg3_sop
note "场景 2（SOP）：先单进程升级，再关掉自动迁移、两副本同时启动"
if migrate server-396 mig_pg3_sop sop; then
  note "  单进程升级成功，alembic -> $(alembic_rev mig_pg3_sop)，耗时 $(timing_of "sop (")s；INVALID 索引：$(invalid_indexes mig_pg3_sop)"
else
  note "  单进程升级失败，见 logs/upgrade_sop.log"
  key_errors "$OUT/logs/upgrade_sop.log" 8 | sed 's/^/    /' | tee -a "$SUMMARY"
fi
t0=$(now)
DB_URL=$(super_url mig_pg3_sop) MIGRATE_ON_START=false mig up -d server-396 server-396-b >/dev/null 2>&1
healthy=0
for container in $(replicas); do
  wait_ready "$container" 120 && healthy=$((healthy + 1))
done
record "两副本启动到健康检查通过" "$t0" "$(now)"
note "  $healthy/2 个副本能查库（POST /api/deployments/count）；用时 $(timing_of "两副本")s"
errors=0
for container in $(replicas); do
  log_file="$OUT/logs/sop_$(service_of "$container").log"
  docker logs "$container" > "$log_file" 2>&1 || true
  lines=$(grep -c -E "Traceback|ERROR|ProgrammingError|already exists|OperationalError|DeadlockDetected" "$log_file" || true)
  errors=$((errors + lines))
  note "    $(service_of "$container")：$(describe "$container")；启动 $(grep -c 'Configure Prefect to communicate with the server' "$log_file" || true) 次，日志共 $(wc -l < "$log_file") 行，报错行数 $lines，/api/health $(health_in "$container")"
done
note "  两副本启动日志里的报错行数：$errors"
stop_servers
note ""

drop_db mig_pg3_race
drop_db mig_pg3_sop
cat "$SUMMARY"
log "完成：$SUMMARY"
