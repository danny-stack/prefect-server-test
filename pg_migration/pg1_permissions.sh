#!/usr/bin/env bash
# PG-1：版本与扩展权限 —— 非 superuser 的普通应用账号（模拟云 RDS 的生产账号）能不能把 3.6.8 升到 3.9.6。
#
# 每个场景都从快照还原一份新库，各自记录：还原时的报错数、alembic 版本、迁移结果和日志里的关键报错
# （默认日志级别下 prefect 不打印逐条 revision 的 "Running upgrade"，出错的迁移看 traceback 里的脚本路径，
# alembic 停在哪看 alembic_version 表）。
#   A. DBA（superuser）预装 pg_trgm，库和全部对象归 app_user，由 app_user 升级   —— RDS 上的常见形态
#   A2. 库归 app_user，pg_trgm 由 app_user 自己装（PG 13+ 上它是 trusted 扩展，库属主就能装），由 app_user 升级
#       —— 预期的生产形态
#   B. 库里没有 pg_trgm（人为 DROP EXTENSION CASCADE），由 app_user 升级    —— 记录精确的报错位置
#   C. 对象归 superuser 所有，由 app_user 升级（“主账号建的库、应用账号来升级”），同一个库试三种力度：
#      C1 什么都不给 / C2 只给运行期需要的 DML 权限（Prefect 文档“数据库权限”那一组 GRANT）/ C3 改由 superuser 升级
#   D. 版本门槛：3.9.6 在 PostgreSQL 13 上能不能从空库建表（对照 16）
set -euo pipefail

source "$(dirname "$0")/lib.sh"
# 失败时打印是哪一行、哪条命令，免得被 set -e 静默掐掉
trap 'echo "[mig] ${BASH_SOURCE[0]##/*} 第 $LINENO 行失败：$BASH_COMMAND" >&2' ERR
experiment_dir pg1
up_postgres
stop_servers
ensure_app_user
[ -s "$SNAPSHOT" ] || { echo "缺少快照 $SNAPSHOT，请先执行 pg_migration/seed.sh" >&2; exit 1; }
SUMMARY="$OUT/pg1_summary.txt"
: > "$SUMMARY"
note() { echo "$*" | tee -a "$SUMMARY"; }
MIGRATION_OK=0

# 普通账号运行 Prefect 所需的最小 DML 权限（Prefect 文档“数据库权限”一节的那组 GRANT），不含任何对象的所有权
DML_GRANTS="grant usage on schema public to $APP_USER;
grant select, insert, update, delete on all tables in schema public to $APP_USER;
alter default privileges in schema public grant select, insert, update, delete on tables to $APP_USER;
grant usage, select on all sequences in schema public to $APP_USER;
alter default privileges in schema public grant usage, select on sequences to $APP_USER;"

# 库里依赖 pg_trgm 的索引（gin_trgm_ops）个数
trgm_index_count() { psql "$1" "select count(*) from pg_indexes where indexdef ~ 'gin_trgm_ops'"; }

# 升级后让 3.9.6 带着这个库起一下（不再自动迁移），确认它真的能用
verify_396() {  # verify_396 <库>
  local container
  container=$(run_server server-396 "$1" PREFECT_SERVER_DATABASE_MIGRATE_ON_START=false)
  if wait_ready "$container" 120; then
    note "  验证：3.9.6 Server 在该库上启动成功并能查库（POST /api/deployments/count 返回 200），随后停掉"
  else
    note "  验证：3.9.6 Server 在该库上启动失败，见 logs/verify_$1.log"
    docker logs "$container" > "$OUT/logs/verify_$1.log" 2>&1 || true
  fi
  docker rm -f "$container" >/dev/null 2>&1 || true
}

# run_upgrade <标签> <库> [迁移账号，默认 prefect]：跑一次 3.9.6 的升级，结果和关键报错写进摘要。
# MIGRATION_OK = 1 / 0 表示成败；函数本身总是返回 0（失败是要记录的结果，不是脚本的错）。
run_upgrade() {
  local label="$1" db="$2" user="${3:-prefect}" before after status
  before=$(alembic_rev "$db")
  if migrate server-396 "$db" "pg1_$label" "USER=$user"; then status=成功; MIGRATION_OK=1; else status="失败（exit $?）"; MIGRATION_OK=0; fi
  after=$(alembic_rev "$db")
  note "  $label（迁移账号 $user）：$status；alembic $before -> $after；耗时 $(timing_of "pg1_$label (")s"
  key_errors "$OUT/logs/upgrade_pg1_$label.log" 14 | sed 's/^/      /' | tee -a "$SUMMARY"
}

# psql_as_app <库> <SQL>：以 app_user 执行（走容器内的本地 socket，不需要密码）
psql_as_app() {
  docker exec -i "$PG_CONTAINER" psql -X -q -A -t -v ON_ERROR_STOP=1 -U "$APP_USER" -d "$1" -c "$2"
}

# run_scenario <名字> <库> <还原方式 dba_ext|own_ext|superuser> <说明> [迁移后、升级前执行的 SQL]
#   dba_ext    库归 app_user，pg_trgm 由 DBA（superuser）预装；由 app_user 自己把快照还原进去，对象就都归它
#   own_ext    同上，但 pg_trgm 由 app_user 自己装（扩展的属主也是 app_user）
#   superuser  整个库由 superuser 还原，库和对象都归 prefect
run_scenario() {
  local name="$1" db="$2" mode="$3" how="$4" pre="${5:-}" errors
  log "场景 $name：$how"
  case "$mode" in
    dba_ext | own_ext)
      create_db "$db" "$APP_USER"
      if [[ "$mode" == dba_ext ]]; then
        psql "$db" "create extension if not exists pg_trgm" >/dev/null
      else
        psql_as_app "$db" "create extension if not exists pg_trgm" >/dev/null
      fi
      pg_restore_db "$db" "$APP_USER" || true
      ;;
    *)
      restore_db "$db"
      ;;
  esac
  errors=$(restore_error_count "$db")
  note "场景 $name：$how；还原报错 $errors 行；alembic $(alembic_rev "$db")；库属主 $(psql "$db" "select pg_get_userbyid(datdba) from pg_database where datname = '$db'")；pg_trgm $(psql "$db" "select coalesce((select '已安装，属主 ' || pg_get_userbyid(extowner) from pg_extension where extname = 'pg_trgm'), '不存在')")；trgm 索引 $(trgm_index_count "$db") 个"
  if (( errors > 0 )); then
    { grep "pg_restore: error" "$OUT/logs/restore_$db.log" || true; } | cut -c1-240 | sed -n '1,5p' | sed 's/^/    /' | tee -a "$SUMMARY"
  fi
  if [[ -n "$pre" ]]; then
    psql "$db" "$pre" > "$OUT/logs/pre_$name.log" 2>&1
    note "  还原后执行：$pre -> $(grep -E "cascades to" "$OUT/logs/pre_$name.log" | cut -c1-200 | tr '\n' ';' | cut -c1-400 || true)"
  fi
}

log "场景 A"
run_scenario A mig_pg1_a dba_ext "DBA（superuser）预装 pg_trgm，库和对象归 app_user，由 app_user 升级"
run_upgrade A mig_pg1_a "$APP_USER"
[[ "$MIGRATION_OK" == 1 ]] && verify_396 mig_pg1_a
note ""

log "场景 A2"
run_scenario A2 mig_pg1_a2 own_ext "库归 app_user，pg_trgm 由 app_user 自己装，由 app_user 升级"
run_upgrade A2 mig_pg1_a2 "$APP_USER"
[[ "$MIGRATION_OK" == 1 ]] && verify_396 mig_pg1_a2
note ""

log "场景 B"
run_scenario B mig_pg1_b own_ext "库里没有 pg_trgm（DROP EXTENSION pg_trgm CASCADE），由 app_user（库属主）升级" "drop extension pg_trgm cascade"
run_upgrade B mig_pg1_b "$APP_USER"
if [[ "$MIGRATION_OK" == 1 ]]; then
  verify_396 mig_pg1_b
  note "  升级后 pg_trgm $(psql mig_pg1_b "select coalesce((select '已安装' from pg_extension where extname = 'pg_trgm'), '仍然不存在')")；trgm 索引 $(trgm_index_count mig_pg1_b) 个"
fi
note ""

log "场景 C：对象归 superuser，由 app_user 升级"
run_scenario C mig_pg1_c superuser "对象归 superuser，由 app_user 升级"
note "  C1：app_user 没有任何权限"
run_upgrade C1 mig_pg1_c "$APP_USER"
note "  C2：只给 app_user 运行期的 DML 权限（USAGE on schema + 表的 SELECT/INSERT/UPDATE/DELETE + 序列），对象仍然归 superuser"
psql mig_pg1_c "$DML_GRANTS" >/dev/null
run_upgrade C2 mig_pg1_c "$APP_USER"
note "  C3：同一个库改由 superuser 升级"
run_upgrade C3_superuser mig_pg1_c
[[ "$MIGRATION_OK" == 1 ]] && verify_396 mig_pg1_c
note ""

# 场景 D：版本门槛
log "场景 D：PostgreSQL 13"
if docker image inspect postgres:13-alpine >/dev/null 2>&1 || docker pull -q postgres:13-alpine >/dev/null 2>&1; then
  docker rm -f pg-migration-13 >/dev/null 2>&1 || true
  docker run -d --name pg-migration-13 --network "${PROJECT}_default" \
    -e POSTGRES_USER=prefect -e POSTGRES_PASSWORD=prefect -e POSTGRES_DB=prefect postgres:13-alpine >/dev/null
  for _ in $(seq 1 60); do
    docker exec pg-migration-13 pg_isready -h 127.0.0.1 -U prefect -d prefect >/dev/null 2>&1 && break
    sleep 1
  done
  for pgver in 13 16; do
    status=0
    t0=$(now)
    if [[ "$pgver" == 13 ]]; then
      mig run --rm --no-deps -T -e "PREFECT_API_DATABASE_CONNECTION_URL=postgresql+asyncpg://prefect:prefect@pg-migration-13:5432/prefect" \
        server-396 prefect server database upgrade -y > "$OUT/logs/upgrade_pg1_d_pg13.log" 2>&1 || status=$?
    else
      drop_db mig_pg1_d16
      psql postgres "create database mig_pg1_d16" >/dev/null
      migrate server-396 mig_pg1_d16 "pg1_d_pg16" || status=$?
    fi
    if [[ "$status" == 0 ]]; then outcome="成功（$(elapsed "$t0" "$(now)")s）"; else outcome="失败（exit $status，$(elapsed "$t0" "$(now)")s）"; fi
    note "场景 D：3.9.6 在 PostgreSQL $pgver 上从空库建表：$outcome"
    key_errors "$OUT/logs/upgrade_pg1_d_pg$pgver.log" 10 | sed 's/^/    /' | tee -a "$SUMMARY"
  done
  docker rm -f pg-migration-13 >/dev/null 2>&1 || true
  drop_db mig_pg1_d16
else
  note "场景 D：拉不到 postgres:13-alpine，跳过"
fi
note ""

for db in mig_pg1_a mig_pg1_a2 mig_pg1_b mig_pg1_c; do drop_db "$db"; done
cat "$SUMMARY"
log "完成：$SUMMARY"
