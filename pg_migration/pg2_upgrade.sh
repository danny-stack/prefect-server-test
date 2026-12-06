#!/usr/bin/env bash
# PG-2：带数据的单进程升级 —— 迁移耗时、锁影响、超时配置的下限。
#
#   1) 3.6.8 -> 3.6.29 与 3.6.8 -> 3.9.6 各在一份快照上跑 prefect server database upgrade -y，
#      全程用 psql \watch 每 250ms 采 pg_locks / pg_stat_activity，前后各采一份统计快照做差；
#   2) 把迁移超时设得很小（1 秒），看迁移被中断后的样子、之后能不能续跑、有没有留下 INVALID 索引
#      （3.6.8 -> 3.9.6 的 11 条迁移里新增的索引几乎都是 CREATE INDEX CONCURRENTLY IF NOT EXISTS 建的，被打断会留下 INVALID 索引）。
#      3.9.6 用独立的 PREFECT_SERVER_DATABASE_MIGRATION_TIMEOUT（asyncpg 的 command_timeout，默认不限）；
#      3.6.29 没有这个设置，迁移跑在应用引擎上，受 PREFECT_SERVER_DATABASE_TIMEOUT（默认 10s）约束，所以各测一组；
#   3) 迁移期间有一个长事务在读 log 表（持有 ACCESS SHARE）。长事务会挡住迁移，有两种形态，各复现一次：
#      3a 长事务从迁移一开始就在：第一条迁移就是 CREATE INDEX CONCURRENTLY，CIC 要等所有比它早的事务结束才开工；
#      3b 升级到只剩最后一条（ALTER TABLE log ADD COLUMN worker_id）时出现长事务：ACCESS EXCLUSIVE 被 ACCESS SHARE 挡住。
#      3b 的超时值取“第 1 步实测最长语句的 2 倍 + 10s”，保证正常的语句都过得去、只有等锁会超时。
#      不设超时的情况下，观察到迁移停住 BLOCK_OBSERVE 秒后由脚本结束长事务，让迁移接着跑。
#   2c) 被超时打断的是一个“没有自动修复迁移”的 CIC 索引：3.9.6 的 CIC 迁移里有 4 条会修复 INVALID
#      （occurred、coalesce_start_time、event_id、deployment_id），最早的两条不会 —— 续跑直接跳过（IF NOT EXISTS），索引永久 INVALID。
#
# 可以只跑其中几步（补跑、调试用）：STEPS=2c ./pg_migration/pg2_upgrade.sh，输出落到 data/pg-migration/pg2-2c/。
set -euo pipefail

source "$(dirname "$0")/lib.sh"
# 失败时打印是哪一行、哪条命令，免得被 set -e 静默掐掉
trap 'echo "[mig] ${BASH_SOURCE[0]##/*} 第 $LINENO 行失败：$BASH_COMMAND" >&2' ERR
# 只跑部分步骤时，输出目录带后缀（pg2-<步骤>），不覆盖整次运行的结果
STEPS="${STEPS:-1 2 2c 3}"
want() { [[ " $STEPS " == *" $1 "* ]]; }
[[ -n "${RUN_TAG:-}" || "$STEPS" == "1 2 2c 3" ]] || RUN_TAG="${STEPS// /-}"
experiment_dir pg2
up_postgres
stop_servers
[ -s "$SNAPSHOT" ] || { echo "缺少快照 $SNAPSHOT，请先执行 pg_migration/seed.sh" >&2; exit 1; }
SUMMARY="$OUT/pg2_summary.txt"
PSQL="docker exec -i $PG_CONTAINER psql -U prefect -d"
BLOCK_OBSERVE="${BLOCK_OBSERVE:-60}"
PENULTIMATE=91e2b8f3d6a4   # 3.9.6 倒数第二条迁移；最后一条 eabe8d83132d 是 ALTER TABLE log ADD COLUMN worker_id
note() { echo "$*" | tee -a "$SUMMARY"; }
: > "$SUMMARY"
snapshot() {  # snapshot <库> <标签>
  "$PY" "$REPO_ROOT/telemetry/pg_stats.py" snapshot --psql "$PSQL $1" --label "$2" --out "$OUT/$2.json" >/dev/null
}
# 语句级统计要把扩展装进这个库（库级计数器不装也有）
enable_statement_stats() { psql "$1" "create extension if not exists pg_stat_statements" >/dev/null 2>&1; }
# 还挂在某个库上的客户端会话（一行摘要）
leftover_sessions() {
  psql postgres "select coalesce(string_agg(pid::text || ' ' || state || ' ' || (now() - xact_start)::text || ' | ' || left(query, 70), ' ; ' order by pid), '无') from pg_stat_activity where datname = '$1' and pid <> pg_backend_pid() and backend_type = 'client backend'"
}
# 等锁期间排在这个库上的会话（pid | 是否拿到锁 | 锁模式 | 对象 | 语句）
queued_locks() {
  psql "$1" "select coalesce(string_agg(a.pid || ' | ' || l.granted || ' | ' || l.mode || ' | ' || coalesce(l.relation::regclass::text, '-') || ' | ' || left(a.query, 60), ' ; ' order by a.pid), '无') from pg_locks l join pg_stat_activity a on a.pid = l.pid where a.datname = '$1' and a.pid <> pg_backend_pid() and l.locktype = 'relation'"
}
# top_table_growth <增量 CSV> [条数]：体积增量最大的表（pg_stats.py diff 的 CSV 里 scope=table:<名>、name=total_bytes 的行）
top_table_growth() {
  { awk -F, '$1 ~ /^table:/ && $2 == "total_bytes" { split($1, a, ":"); printf "%+10.1f MB  %s\n", $5 / 1048576, a[2] }' "$1" || true; } \
    | sort -nr | sed -n "1,${2:-6}p"
}
# 后台跑一次迁移： Mig_PID / MIG_STATUS
migrate_in_background() {  # migrate_in_background <server-service> <库> <标签> [KEY=VALUE ...]
  migrate "$@" &
  MIG_PID=$!
}
# 等后台迁移结束，MIG_STATUS = 成功 / 失败（exit N）
wait_migration() {
  wait "$MIG_PID" && MIG_STATUS=成功 || MIG_STATUS="失败（exit $?）"
}
# 一次“带长事务的迁移”的公共收尾：停采样、存 PG 日志、锁清单、耗时
finish_blocked_case() {  # finish_blocked_case <库> <标签> <PG 日志起点>
  stop_lock_log
  save_pg_log_window "$2" "$3"
  summarize_locks "$1"
  note "  结果：$MIG_STATUS；alembic -> $(alembic_rev "$1")；耗时 $(timing_of "$2 (")s"
  sed -n '/== 锁等待/,/^$/p' "$OUT/locks_summary.txt" | sed -n '2,4p' | cut -c1-230 | sed 's/^/    /' | tee -a "$SUMMARY"
  note "    PG 服务端日志里的锁等待记录（log_lock_waits=on）："
  { grep -A1 "still waiting for" "$OUT/logs/postgres_$2.log" || true; } | cut -c1-260 | sed -n '1,4p' | sed 's/^/      /' | tee -a "$SUMMARY"
}

# ---------------------------------------------------------------- 1) 正常升级
longest_396_ms=0
if want 1; then
for target in 3629 396; do
  db="mig_pg2_$target"
  log "1) 3.6.8 -> $target：还原快照、采前快照、升级、采后快照"
  restore_db "$db"
  enable_statement_stats "$db"
  enable_statement_logging "$db" 100ms
  base_rev=$(alembic_rev "$db")
  size_before=$(psql "$db" "select pg_size_pretty(pg_database_size('$db'))")
  snapshot "$db" "before_$target"
  start_lock_log "$db"
  t_pg_log=$(now)
  if migrate "server-$target" "$db" "$target"; then status=成功; else status="失败（exit $?）"; fi
  stop_lock_log
  save_pg_log_window "$target" "$t_pg_log"
  snapshot "$db" "after_$target"
  "$PY" "$REPO_ROOT/telemetry/pg_stats.py" diff "$OUT/before_$target.json" "$OUT/after_$target.json" \
    --out "$OUT/pg_delta_$target.csv" > "$OUT/pg_delta_$target.txt"
  summarize_locks "$db"
  revision_chain "server-$target" "$base_rev" > "$OUT/chain_$target.txt"
  note "3.6.8 -> $target：$status；alembic $base_rev -> $(alembic_rev "$db")；共 $(wc -l < "$OUT/chain_$target.txt") 个迁移；INVALID 索引：$(invalid_indexes "$db")"
  key_errors "$OUT/logs/upgrade_$target.log" 8 | sed 's/^/    /' | tee -a "$SUMMARY"
  { grep "^$target (" "$OUT/timings.csv" || true; } | sed 's/^/    /' | tee -a "$SUMMARY"
  note "    库体积：$size_before -> $(psql "$db" "select pg_size_pretty(pg_database_size('$db'))")；$(grep -o '库体积 [^；]*' "$OUT/pg_delta_$target.txt" | sed 's/库体积 //')；$(grep -o 'WAL 生成量（LSN 差）.*' "$OUT/pg_delta_$target.txt" | head -1)"
  note "    体积增量最大的表："
  top_table_growth "$OUT/pg_delta_$target.csv" 6 | sed 's/^/      /' | tee -a "$SUMMARY"
  note "    锁等待 / 重锁持有时长（每 250ms 采样，时长 = 采样点数 × 0.25s）："
  sed -n '1,12p' "$OUT/locks_summary.txt" | cut -c1-230 | sed 's/^/      /' | tee -a "$SUMMARY"
  note "    PG 服务端日志里超过 100ms 的语句（精确耗时）："
  long_statements "$OUT/logs/postgres_$target.log" 10 | sed 's/^/      /' | tee -a "$SUMMARY"
  note "    PG 服务端日志里的锁等待记录（log_lock_waits=on，等待超过 200ms 才记）："
  { grep -A1 "still waiting for" "$OUT/logs/postgres_$target.log" || true; } | cut -c1-230 | sed -n '1,8p' | sed 's/^/      /' | tee -a "$SUMMARY"
  [[ "$target" == 396 ]] && longest_396_ms=$(long_statements "$OUT/logs/postgres_396.log" 1 | awk '{print $1+0}')
  drop_db "$db"
  note ""
done
fi

# ---------------------------------------------------------------- 2) 很小的迁移超时
# timeout_case <标签> <server-service> <环境变量...>：还原 → 带很小的超时跑迁移 → 不设超时再跑一次
timeout_case() {
  local label="$1" service="$2" db base_rev
  shift 2
  db="mig_pg2_$label"
  log "2) $label：$*"
  restore_db "$db"
  base_rev=$(alembic_rev "$db")
  if migrate "$service" "$db" "$label" "$@"; then
    note "$label（$*）：迁移成功（每个语句都在 1s 内完成了），alembic -> $(alembic_rev "$db")"
  else
    note "$label（$*）：迁移失败，alembic 停在 $(alembic_rev "$db")（起点 $base_rev 即 3.6.8），耗时 $(timing_of "$label (")s"
  fi
  key_errors "$OUT/logs/upgrade_$label.log" 12 | sed 's/^/    /' | tee -a "$SUMMARY"
  note "    中断后服务端还挂在 $db 上的会话（被超时掐掉的那条语句可能还在服务端跑）："
  { leftover_sessions "$db" || true; } | cut -c1-300 | sed 's/^/      /' | tee -a "$SUMMARY"
  note "    此时的 INVALID 索引：$(invalid_indexes "$db")"
  note "    之后不设超时再跑一次，能不能接着升上去："
  if migrate "$service" "$db" "${label}_resume"; then
    note "    可以：续跑到 $(alembic_rev "$db")，耗时 $(timing_of "${label}_resume (")s"
  else
    note "    不行（exit $?），alembic 停在 $(alembic_rev "$db")，见 logs/upgrade_${label}_resume.log"
  fi
  key_errors "$OUT/logs/upgrade_${label}_resume.log" 8 | sed 's/^/      /' | tee -a "$SUMMARY"
  note "    续跑之后的 INVALID 索引：$(invalid_indexes "$db")"
  drop_db "$db"
  note ""
}
if want 2; then
  timeout_case timeout_396 server-396 PREFECT_SERVER_DATABASE_MIGRATION_TIMEOUT=1
  timeout_case timeout_3629 server-3629 PREFECT_SERVER_DATABASE_TIMEOUT=1
fi

# ---------------------------------------------------------------- 2c) 打断一个没有自动修复迁移的 CIC 索引
# 3.9.6 的 CIC 迁移里有 4 条带修复逻辑（occurred / coalesce_start_time 用 REINDEX，event_id / deployment_id 先 DROP 再建），
# 只有最早的两条没有：ix_flow_run__schedule_id_scheduler（第一条迁移 a1b2c3d4e5f6，实测 0.5 ~ 1.2s）和
# ix_task_run__state_type_start_time。这里用 0.3s 超时掐掉第一条，看续跑之后它是什么样。
if want 2c; then
  db=mig_pg2_invalid
  log "2c) 超时打断一个没有自动修复迁移的 CIC 索引"
  restore_db "$db"
  if migrate server-396 "$db" "invalid_timeout" PREFECT_SERVER_DATABASE_MIGRATION_TIMEOUT=0.3; then
    note "2c) 带 0.3s 超时跑迁移：成功（没有语句超过 0.3s）"
  else
    note "2c) 带 0.3s 超时跑迁移：失败，alembic 停在 $(alembic_rev "$db")，耗时 $(timing_of "invalid_timeout (")s；INVALID 索引：$(invalid_indexes "$db")"
  fi
  key_errors "$OUT/logs/upgrade_invalid_timeout.log" 8 | sed 's/^/    /' | tee -a "$SUMMARY"
  if migrate server-396 "$db" "invalid_resume"; then
    note "    不设超时续跑：成功，alembic -> $(alembic_rev "$db")，耗时 $(timing_of "invalid_resume (")s"
  else
    note "    不设超时续跑：失败，alembic 停在 $(alembic_rev "$db")，见 logs/upgrade_invalid_resume.log"
  fi
  key_errors "$OUT/logs/upgrade_invalid_resume.log" 6 | sed 's/^/      /' | tee -a "$SUMMARY"
  note "    续跑之后的 INVALID 索引：$(invalid_indexes "$db")"
  note "    库里所有新索引的有效性：$(psql "$db" "select string_agg(c.relname || '=' || i.indisvalid::text, ', ' order by c.relname) from pg_index i join pg_class c on c.oid = i.indexrelid where c.relname in ('ix_event_resources__occurred', 'ix_event_resources__event_id', 'ix_flow_run__schedule_id_scheduler', 'ix_flow_run__deployment_id', 'ix_flow_run__state_type_coalesce_start_time', 'ix_task_run__state_type_start_time')")"
  drop_db "$db"
  note ""
fi

# ---------------------------------------------------------------- 3) 被长事务挡住
if want 3; then
lock_timeout=$(( longest_396_ms / 1000 * 2 + 10 ))
note "3) 迁移被长事务挡住。3.9.6 第 1 步实测最长语句 ${longest_396_ms} ms，3b 里的超时取它的 2 倍 + 10s = ${lock_timeout}s"
note ""

# 3a) 长事务从迁移一开始就在
log "3a) 长事务从迁移一开始就在（不设超时）"
db=mig_pg2_block_cic
restore_db "$db"
start_holder "$db"
wait_holder "$db"
start_lock_log "$db"
t_pg_log=$(now)
migrate_in_background server-396 "$db" "block_cic"
if stall=$(wait_for_migration_stall "$db" 900); then
  t_stall=$(now)
  note "3a) 不设超时，长事务从迁移一开始就在：迁移停住了 -> $stall"
  note "    此时 alembic = $(alembic_rev "$db")（还没动）；迁移进程的会话：$({ leftover_sessions "$db" || true; } | cut -c1-300)"
  sleep "$BLOCK_OBSERVE"
  note "    停着的这 $BLOCK_OBSERVE 秒里，普通查询 select count(*) from log：$(reader_probe "$db")"
  note "    停着的这 $BLOCK_OBSERVE 秒里，普通查询 select count(*) from flow_run：$(reader_probe "$db" flow_run)"
  release_holder "$db" >/dev/null
  note "    人为结束长事务：迁移一共停了 $(elapsed "$t_stall" "$(now)")s，然后接着跑"
else
  note "3a) 迁移全程没有出现持续 3 秒以上的等锁（长事务没有挡住它？见 logs/upgrade_block_cic.log）"
  release_holder "$db" >/dev/null
fi
wait_migration
finish_blocked_case "$db" "block_cic" "$t_pg_log"
kill "$HOLDER" 2>/dev/null || true
wait "$HOLDER" 2>/dev/null || true
note ""
drop_db "$db"

# 3b) 升级到只剩最后一条（ALTER TABLE log）时出现长事务
log "3b) 只剩最后一条 ALTER TABLE log ADD COLUMN worker_id 时出现长事务"
db=mig_pg2_block_alter
restore_db "$db"
if migrate server-396 "$db" "block_pre" -- prefect server database upgrade -y -r "$PENULTIMATE"; then
  note "3b) 准备：先单进程升到倒数第二条 $PENULTIMATE，只剩最后一条 eabe8d83132d（ALTER TABLE log ADD COLUMN worker_id）：成功，耗时 $(timing_of 'block_pre (')s"
else
  note "3b) 准备：升到倒数第二条失败，见 logs/upgrade_block_pre.log"
  key_errors "$OUT/logs/upgrade_block_pre.log" 8 | sed 's/^/    /' | tee -a "$SUMMARY"
fi

# 3b-不设超时
note "3b-不设超时：长事务在读 log 表，迁移跑最后一条"
start_holder "$db"
wait_holder "$db"
start_lock_log "$db"
t_pg_log=$(now)
migrate_in_background server-396 "$db" "block_alter_none"
if stall=$(wait_for_migration_stall "$db" 300); then
  t_stall=$(now)
  note "  迁移停住了 -> $stall"
  note "    排在锁上的会话：$(queued_locks "$db" | cut -c1-400)"
  sleep "$BLOCK_OBSERVE"
  note "    等锁的这 $BLOCK_OBSERVE 秒里，普通查询 select count(*) from log：$(reader_probe "$db")"
  note "    同时另一个写入（insert into log）：$(writer_probe "$db")"
  release_holder "$db" >/dev/null
  note "    人为结束长事务：迁移等了 $(elapsed "$t_stall" "$(now)")s，然后接着跑"
else
  note "  迁移没有出现持续 3 秒以上的等锁（见 logs/upgrade_block_alter_none.log）"
  release_holder "$db" >/dev/null
fi
wait_migration
finish_blocked_case "$db" "block_alter_none" "$t_pg_log"
kill "$HOLDER" 2>/dev/null || true
wait "$HOLDER" 2>/dev/null || true
note "    这一步之后 log 表的列数：$(psql "$db" "select count(*) from information_schema.columns where table_name = 'log'")（worker_id $(psql "$db" "select count(*) from information_schema.columns where table_name = 'log' and column_name = 'worker_id'") 列）"
note ""

# 3b-设超时：库先退回倒数第二条
if migrate server-396 "$db" "block_back" -- prefect server database downgrade -y -r "$PENULTIMATE"; then
  note "3b-设超时：先 downgrade 回 $PENULTIMATE：成功，alembic $(alembic_rev "$db")，耗时 $(timing_of 'block_back (')s"
else
  note "3b-设超时：downgrade 回倒数第二条失败，见 logs/upgrade_block_back.log"
  key_errors "$OUT/logs/upgrade_block_back.log" 8 | sed 's/^/    /' | tee -a "$SUMMARY"
fi
note "3b-设超时=${lock_timeout}s：长事务在读 log 表，迁移跑最后一条"
start_holder "$db"
wait_holder "$db"
start_lock_log "$db"
t_pg_log=$(now)
migrate_in_background server-396 "$db" "block_alter_timeout" "PREFECT_SERVER_DATABASE_MIGRATION_TIMEOUT=$lock_timeout"
stall=$(wait_for_migration_stall "$db" 120 || true)
[[ -n "$stall" ]] && note "  迁移停住了 -> $stall"
wait_migration
finish_blocked_case "$db" "block_alter_timeout" "$t_pg_log"
key_errors "$OUT/logs/upgrade_block_alter_timeout.log" 8 | sed 's/^/    /' | tee -a "$SUMMARY"
note "    迁移进程已经因超时退出之后，普通查询 select count(*) from log（statement_timeout=5s）：$(reader_probe "$db")"
note "    此时的会话和锁：$(queued_locks "$db" | cut -c1-500)"
release_holder "$db" >/dev/null
wait_no_clients "$db" 60 || note "    警告：长事务结束 60s 后库上还有别的会话"
kill "$HOLDER" 2>/dev/null || true
wait "$HOLDER" 2>/dev/null || true
note "    长事务结束之后，普通查询 select count(*) from log：$(reader_probe "$db")"
note "    不设超时再跑一次："
if migrate server-396 "$db" "block_alter_timeout_resume"; then
  note "    可以：续跑到 $(alembic_rev "$db")，耗时 $(timing_of 'block_alter_timeout_resume (')s"
else
  note "    不行，alembic 停在 $(alembic_rev "$db")，见 logs/upgrade_block_alter_timeout_resume.log"
  key_errors "$OUT/logs/upgrade_block_alter_timeout_resume.log" 8 | sed 's/^/      /' | tee -a "$SUMMARY"
fi
drop_db "$db"
note ""
fi

cat "$SUMMARY"
log "完成：$SUMMARY"
