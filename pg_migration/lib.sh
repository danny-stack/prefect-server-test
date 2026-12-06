#!/usr/bin/env bash
# PG-1 ～ PG-5 实验脚本的公共函数（由各脚本 source，不单独执行）。
#
# 约定：
#   * compose 项目 prefect-pg-migration，PostgreSQL 容器名 pg-migration，superuser 是 prefect；
#   * 要迁移的库一律从 pg_migration/snapshots/baseline_368.dump 还原（restore_db）；
#   * 每个实验的输出写到 data/pg-migration/<实验名>/：各步日志在 logs/，耗时在 timings.csv。
#   * 库的连接串、是否启动时自动迁移、迁移超时等按场景用环境变量传给一次性容器（migrate / run_server）。

MIG_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$MIG_ROOT/.." && pwd)"
PROJECT=prefect-pg-migration
PG_CONTAINER=pg-migration
SNAPSHOT="$MIG_ROOT/snapshots/baseline_368.dump"
SNAPSHOT_IN_CONTAINER=/snapshots/baseline_368.dump
OUT_ROOT="${PG_MIG_OUT:-$REPO_ROOT/data/pg-migration}"
PY="$REPO_ROOT/.venv/bin/python"
APP_USER=app_user
APP_PASSWORD=app_pwd
LOCK_LOG_DB=mig_lock_log

mig() { docker compose -f "$MIG_ROOT/docker-compose.yml" -p "$PROJECT" "$@"; }
log() { echo "[mig] $(date -u +%FT%TZ) $*"; }
now() { date +%s.%N; }
elapsed() { awk -v a="$1" -v b="$2" 'BEGIN { printf "%.1f", b - a }'; }

# 摘要类的辅助函数一律在末尾 return 0、内部的 grep / awk 都包 || true：
# 脚本开着 set -e + pipefail，“没匹配到”不能把整个实验脚本掐掉。确实该失败的步骤（还原、迁移）由调用方检查返回码。

# psql <库> <SQL>：以 superuser 执行，只输出结果行
psql() {
  docker exec -i "$PG_CONTAINER" psql -X -q -A -t -v ON_ERROR_STOP=1 -U prefect -d "$1" -c "$2"
}

# experiment_dir <名字>：建好输出目录，全局 OUT 指向它。重跑时把上一次的 timings.csv 挪成 timings.prev.csv，
# 免得上一次（比如中途被掐掉的）运行的行和这一次的混在一起。
# RUN_TAG=<后缀>：只补跑某几步时用，输出写到 data/pg-migration/<实验名>-<后缀>/，不覆盖整次运行的结果。
experiment_dir() {
  OUT="$OUT_ROOT/$1${RUN_TAG:+-$RUN_TAG}"
  mkdir -p "$OUT/logs"
  echo "date_utc=$(date -u +%FT%TZ)" > "$OUT/params.txt"
  [[ ! -f "$OUT/timings.csv" ]] || mv "$OUT/timings.csv" "$OUT/timings.prev.csv"
}

# record <步骤> <开始> <结束>：往 timings.csv 追加一行
record() {
  local seconds
  seconds=$(elapsed "$2" "$3")
  echo "$1,$seconds" >> "$OUT/timings.csv"
  log "$1 耗时 ${seconds}s"
}

up_postgres() { mig up -d --wait postgres >/dev/null; }

# 停掉并删掉本项目的全部 Server 容器。
# 注意 docker compose rm --stop 只处理“已经停掉”的服务容器，对 run_server（compose run）起的、还在跑的
# 一次性容器不起作用。上一次运行中途失败留下的这种容器会一直占着 4301/4303 端口、还会连着库写数据
# （还原到一半的库被它写进一条 flow_run 就会报外键错误），所以这里再按 compose 的 label 兜底强删一遍。
stop_servers() {
  local service ids id_list=""
  mig rm -sf --stop server-368 server-3629 server-396 server-396-b >/dev/null 2>&1 || true
  # docker ps 的多个 label= 过滤条件之间是 AND，所以按服务逐个查，再一起删
  for service in server-368 server-3629 server-396 server-396-b; do
    ids=$(docker ps -aq --filter "label=com.docker.compose.project=$PROJECT" --filter "label=com.docker.compose.service=$service" 2>/dev/null || true)
    id_list="$id_list $ids"
  done
  [[ -z "${id_list// /}" ]] || docker rm -f $id_list >/dev/null 2>&1 || true
  docker rm -f mig-worker-368 mig-worker-396 >/dev/null 2>&1 || true
}

super_url() { echo "postgresql+asyncpg://prefect:prefect@postgres:5432/$1"; }
app_url() { echo "postgresql+asyncpg://$APP_USER:$APP_PASSWORD@postgres:5432/$1"; }
alembic_rev() { psql "$1" "select version_num from alembic_version"; }
BASE_REV=9e83011d1f2a   # 3.6.8 的 head

# ---------------------------------------------------------------- 账号 / 库 / 还原
# ensure_app_user：普通账号 app_user（可登录，非 superuser，不能建库 / 建角色），模拟云 RDS 上的应用账号；已存在则跳过
ensure_app_user() {
  [[ "$(psql postgres "select 1 from pg_roles where rolname = '$APP_USER'")" == 1 ]] \
    || psql postgres "create role $APP_USER login password '$APP_PASSWORD' nosuperuser nocreatedb nocreaterole" >/dev/null
}

# drop_db <库>：踢掉连接后删库；库不存在时静默通过
drop_db() { psql postgres "drop database if exists \"$1\" with (force)" >/dev/null 2>&1; }

# key_errors <迁移日志> [条数]：从升级 / 降级的失败日志里挑出定位用的行（去重）。
# 默认日志级别下 prefect 不打印逐条 revision 的 "Running upgrade"，所以出错的是哪条迁移
# 要看 traceback 里的迁移脚本路径，最后停在哪个 revision 看 alembic_version 表。
# 永远返回 0：没有匹配（迁移成功）不是错误。
# 注意：下面每个 grep 都包在 { … || true } 里。脚本开着 set -e + pipefail，
# grep 没匹配到（迁移成功时就是这种情况）会让整条管道返回 1，不包的话函数在这里就被 errexit 掐掉，后面的 return 0 走不到。
key_errors() {
  { grep -E "_migrations/versions/|^[A-Za-z_.]*(Error|Exception)\b|^\[SQL|^DETAIL|^HINT|permission denied|must be owner|does not exist|already exists|canceling|Timeout|timeout expired|invalid" "$1" 2>/dev/null || true; } \
    | { grep -v -E "^  File .*/(alembic|sqlalchemy|asyncpg)/" || true; } \
    | sed -E 's#^.*/_migrations/versions/#迁移脚本: versions/#; s#^sqlalchemy\.exc\.[A-Za-z]+: ##' \
    | awk '!seen[$0]++' | cut -c1-260 | sed -n "1,${2:-14}p"
  return 0
}

# timing_of <标签开头>：timings.csv 里以它开头的最后一行的秒数（标签里可能带逗号，所以取最后一个字段）
timing_of() { awk -F, -v key="$1" 'index($0, key) == 1 { seconds = $NF } END { print seconds + 0 }' "$OUT/timings.csv"; }

# create_db <库> [属主，默认 prefect]：删掉同名库，建一个空库
create_db() {
  drop_db "$1"
  psql postgres "create database \"$1\" owner \"${2:-prefect}\"" >/dev/null
}

# restore_error_count <库>：还原日志里 pg_restore 报错的行数（没有日志或没有报错都是 0）
restore_error_count() { grep -c "pg_restore: error" "$OUT/logs/restore_$1.log" 2>/dev/null || true; }

# pg_restore_db <库> [执行还原的账号，默认 prefect]：把快照还原进一个已经建好的空库。
# 不带 -C（库和属主由调用方决定）、--no-owner（对象归执行还原的账号；云 RDS 上也不能把对象 OWNER 给主账号）。
# 退出码 = pg_restore 的退出码（有任何报错就是 1），日志在 logs/restore_<库>.log。
pg_restore_db() {
  local db="$1" user="${2:-prefect}" t0 status
  t0=$(now)
  status=0
  docker exec "$PG_CONTAINER" pg_restore -j "${RESTORE_JOBS:-4}" --no-owner -U "$user" -d "$db" "$SNAPSHOT_IN_CONTAINER" \
    > "$OUT/logs/restore_$db.log" 2>&1 || status=$?
  record "pg_restore -j ${RESTORE_JOBS:-4} -> $db (as $user)" "$t0" "$(now)"
  return $status
}

# restore_db <库>：从快照还原出一个新库（superuser 执行，库和对象都归 prefect）。
# 还原后补一次 ANALYZE：pg_restore 不带优化器统计，不补的话迁移里的 SQL 会按“空表”做计划，和线上不一样。
# 还原有报错时把前几行打出来；只有 alembic_version 不在 3.6.8 的 head 上才算还原失败（返回 1）。
restore_db() {
  local db="$1" t0 errors
  create_db "$db"
  pg_restore_db "$db" || true
  errors=$(restore_error_count "$db")
  if (( errors > 0 )); then
    log "警告：还原 $db 时 pg_restore 报错 $errors 行（前 5 行）："
    { grep "pg_restore: error" "$OUT/logs/restore_$db.log" || true; } | cut -c1-240 | sed -n '1,5p' | sed 's/^/    /'
  fi
  t0=$(now)
  psql "$db" "analyze" >/dev/null
  record "analyze $db" "$t0" "$(now)"
  [[ "$(alembic_rev "$db")" == "$BASE_REV" ]] || { log "还原失败：$db 的 alembic_version 不是 $BASE_REV"; return 1; }
}

# revision_chain <server-service> <起点 revision>：列出镜像里从起点之后到 head 的迁移
# （版本号、文件名、文件里的标题行）。迁移链直接读镜像里的 alembic 脚本，不需要连库。
revision_chain() {
  mig run --rm --no-deps -T -e "BASE_REV=$2" "$1" python -c \
    'import os, pathlib, re
import prefect.server.database
root = pathlib.Path(prefect.server.database.__file__).parent / "_migrations" / "versions" / "postgresql"
revs = {}
for path in sorted(root.glob("*.py")):
    text = path.read_text()
    rev = re.search(r"^revision\s*=\s*[\"\x27]([0-9a-f]+)", text, re.M)
    down = re.search(r"^down_revision\s*=\s*(?:None|[\"\x27]([0-9a-f]+))", text, re.M)
    if not rev:
        continue
    doc = re.search(r"\"\"\"(.+?)\"\"\"", text, re.S)
    title = doc.group(1).strip().splitlines()[0] if doc else ""
    revs[rev.group(1)] = (down.group(1) if down and down.group(1) else None, path.name, title)
downs = {value[0] for value in revs.values()}
current = next(rev for rev in revs if rev not in downs)
chain = []
while current and current != os.environ["BASE_REV"]:
    chain.append(current)
    current = revs[current][0]
for rev in reversed(chain):
    print(f"{rev}  {revs[rev][1]}  | {revs[rev][2]}")
' 2> >(grep -v -E "^ (Network|Volume|Container) |Creating|Created$|^$" >&2)
}

# migrate <server-service> <库> <标签> [USER=<账号>] [KEY=VALUE ...] [-- <prefect 子命令，默认 server database upgrade -y>]
# 在一次性容器里执行一条 prefect 命令。连库账号默认是 superuser prefect，传 USER=app_user 换成普通账号；
# 其余 KEY=VALUE 原样作为环境变量带进容器（例如 PREFECT_SERVER_DATABASE_MIGRATION_TIMEOUT）。
# 失败时不中断脚本：返回码交给调用方，日志在 logs/upgrade_<标签>.log。
migrate() {
  local service="$1" db="$2" label="$3" user=prefect t0 status url
  shift 3
  local envs=() kv command=(prefect server database upgrade -y)
  while [[ $# -gt 0 ]]; do
    if [[ "$1" == "--" ]]; then
      shift
      command=("$@")
      break
    fi
    kv="$1"
    [[ "$kv" == USER=* ]] && user="${kv#USER=}" || envs+=(-e "$kv")
    shift
  done
  [[ "$user" == prefect ]] && url=$(super_url "$db") || url=$(app_url "$db")
  t0=$(now)
  # 不写成“先执行、再 status=$?”：调用方没把 migrate 放进 if 里时（比如后台跑），set -e 会在命令失败的那一行直接掐掉脚本，耗时就没记上
  status=0
  mig run --rm --no-deps "${envs[@]}" -e "PREFECT_API_DATABASE_CONNECTION_URL=$url" \
    "$service" "${command[@]}" > "$OUT/logs/upgrade_$label.log" 2>&1 || status=$?
  record "$label ($service, as $user)" "$t0" "$(now)"
  return $status
}

# run_server <server-service> <库名> [KEY=VALUE ...]：后台启动一个 Server，返回容器名
# 启动时是否自动迁移由调用方通过环境变量传（不传就是 compose 里的默认值）。
# --service-ports：docker compose run 默认不发布服务的端口，宿主机上的 loadgen 要能访问到。
run_server() {
  local service="$1" db="$2"
  shift 2
  local envs=() kv
  for kv in "$@"; do envs+=(-e "$kv"); done
  mig run -d --no-deps --service-ports "${envs[@]}" -e "PREFECT_API_DATABASE_CONNECTION_URL=$(super_url "$db")" "$service"
}

# run_server 起的是一次性 run 容器，网络上没有 "server-396" 这样的服务名别名（alias 只有它自己的容器名），
# 所以别的容器要访问它只能用容器名；下面三个函数把这件事包起来。
# container_name <容器 ID 或名字>：不带前导斜杠的容器名
container_name() { docker inspect -f '{{.Name}}' "$1" | sed 's#^/##'; }
# server_url <容器>：同一个 compose 网络里别的容器（Worker、SDK）访问这个 Server 用的 API 地址
server_url() { echo "http://$(container_name "$1"):4200/api"; }
# health_in <容器>：在容器内部请求 /api/health，输出状态码（不通时输出 不通）
health_in() {
  docker exec "$1" python -c "
import urllib.request
print(urllib.request.urlopen('http://127.0.0.1:4200/api/health', timeout=3).status)" 2>/dev/null || echo 不通
}

# wait_ready <容器名> <超时秒>：在容器内部等 Server 真的能查库（Server 服务不发布端口）。
# /api/health 不查库，启动迁移还在跑的时候也会返回 200，所以要拿一个真的要读表的接口来判断。
wait_ready() {
  local deadline=$(( $(date +%s) + $2 ))
  until docker exec "$1" python -c "
import urllib.request
request = urllib.request.Request('http://127.0.0.1:4200/api/deployments/count', data=b'{}', headers={'content-type': 'application/json'})
urllib.request.urlopen(request, timeout=3)
" >/dev/null 2>&1; do
    [[ "$(docker inspect -f '{{.State.Running}}' "$1" 2>/dev/null)" == true ]] || { log "$1 已经退出"; return 1; }
    (( $(date +%s) < deadline )) || { log "$1 在 $2 秒内没有就绪"; return 1; }
    sleep 1
  done
}

# ---------------------------------------------------------------- 锁轮询
# 在一个独立的小库里用 psql \watch 每 250ms 采一次目标库的锁与活动会话，写进 lock_log 表。
# 只记三类：等锁的会话、持有重锁（ACCESS EXCLUSIVE / SHARE / EXCLUSIVE）的关系锁、正在执行的 DDL。
# 轮询会话连的是 mig_lock_log 库，不会出现在目标库的连接里。

start_lock_log() {  # start_lock_log <目标库>
  psql postgres "select 1 from pg_database where datname = '$LOCK_LOG_DB'" | grep -q 1 || psql postgres "create database $LOCK_LOG_DB" >/dev/null
  psql "$LOCK_LOG_DB" "create table if not exists lock_log (at timestamptz default now(), pid int, state text, granted bool, locktype text, mode text, relation oid, transactionid text, query text, state_age_ms bigint); truncate lock_log" >/dev/null 2>&1
  docker exec -i "$PG_CONTAINER" psql -X -q -A -t -v ON_ERROR_STOP=0 -U prefect -d "$LOCK_LOG_DB" -v target="$1" > "$OUT/logs/lock_watch.log" 2>&1 <<'SQL' &
insert into lock_log (pid, state, granted, locktype, mode, relation, transactionid, query, state_age_ms)
select a.pid, a.state, l.granted, l.locktype, l.mode, l.relation, l.transactionid::text, left(a.query, 300),
       (extract(epoch from now() - a.state_change) * 1000)::bigint
from pg_locks l
join pg_stat_activity a on a.pid = l.pid
where a.datname = :'target' and a.pid <> pg_backend_pid()
  and l.locktype in ('relation', 'transactionid')
  and (not l.granted
       or (l.locktype = 'relation'
           and l.mode in ('AccessExclusiveLock', 'ShareLock', 'ExclusiveLock', 'ShareRowExclusiveLock'))
       or a.query ~* '^\s*(ALTER|CREATE|DROP|TRUNCATE|LOCK|COMMENT)')
\watch 0.25
SQL
  LOCK_LOGGER=$!
}

stop_lock_log() {
  [[ -n "${LOCK_LOGGER:-}" ]] && kill "$LOCK_LOGGER" 2>/dev/null || true
  docker exec "$PG_CONTAINER" pkill -f "psql.*$LOCK_LOG_DB" 2>/dev/null || true
  sleep 1
}

# 一行一条：pid | 锁模式 | 对象 | 首次看到 ~ 最后看到 | 采样点数 × 0.25s | 语句
LOCK_LINE="select pid || ' | ' || mode || ' | ' || locktype || ' | ' || coalesce(relation::text, transactionid, '-') || ' | ' || to_char(min(at), 'HH24:MI:SS.MS') || ' ~ ' || to_char(max(at), 'HH24:MI:SS.MS') || ' | ' || round(count(*) * 0.25, 1) || 's | ' || left(min(query), 170) from lock_log"

# save_pg_log_window <标签> <起点（now 的返回值）>：把这段时间的 PG 服务端日志存到 logs/postgres_<标签>.log。
# log_min_duration_statement=1s：超过 1s 的语句会带精确耗时记在这里。
save_pg_log_window() {
  docker logs --since "$(date -u -d "@${2%.*}" +%FT%TZ)" --until "$(date -u +%FT%TZ)" "$PG_CONTAINER" \
    > "$OUT/logs/postgres_$1.log" 2>&1 || true
}

# long_statements <PG 日志> [条数]：日志里带耗时的语句（耗时门槛见 log_min_duration_statement），按耗时从长到短。
# PG 把多行 SQL 写在 "duration: … ms  statement: …" 这一行的后面几行，这里拼回一行。
long_statements() {
  { awk '
    function flush() {
      if (pending) {
        gsub(/[ \t\r]+/, " ", text)
        sub(/^ /, "", text)
        printf "%8.0f ms | %s\n", d, substr(text, 1, 170)
        pending = 0
      }
    }
    /duration: [0-9.]+ ms/ {
      flush()
      if (match($0, /duration: [0-9.]+ ms/)) {
        d = substr($0, RSTART + 10, RLENGTH - 13) + 0
        stmt = $0
        sub(/^.*duration: [0-9.]+ ms +/, "", stmt)
        sub(/^(statement|execute [^:]*): +/, "", stmt)
        text = stmt
        pending = 1
      }
      next
    }
    pending && /^[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9] / { flush(); next }
    pending && /^[[:space:]]*$/ { flush(); next }
    pending && /DETAIL: +parameters/ { next }
    pending { line = $0; gsub(/^[ \t\r]+|[ \t\r]+$/, "", line); text = text " " line }
    END { flush() }
  ' "$1" 2>/dev/null || true; } | sort -nr | sed -n "1,${2:-8}p"
  return 0
}

# deadlock_details <PG 日志> <库> [行数]：PG 服务端日志里的死锁现场 —— 谁在等谁（log_lock_waits / deadlock_timeout
# 触发的 "detected deadlock … waits for …; blocked by process …"），以及每个进程当时在跑的语句；关系 OID 换成表名。
deadlock_details() {
  local oids names
  oids=$({ grep -o "relation [0-9]\+" "$1" || true; } | awk '{print $2}' | sort -un | paste -sd, -)
  names=""
  [[ -z "$oids" ]] || names=$(psql "$2" "select oid || '=' || (oid::regclass)::text from pg_class where oid in ($oids)" 2>/dev/null || true)
  { awk '
    function flush_stmt() {
      if (who != "") { print "    " who ": " substr(stmt, 1, 220); who = "" }
    }
    /detected deadlock|waits for .*blocked by process/ {
      flush_stmt()
      line = $0
      sub(/^[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9] [0-9:.]+ [A-Z]+ /, "", line)
      gsub(/^[ \t]+/, "", line)
      print "    " line
      next
    }
    /Process [0-9]+: *$/ {
      flush_stmt()
      if (match($0, /Process [0-9]+/)) who = substr($0, RSTART, RLENGTH)
      stmt = ""
      while ((getline nextline) > 0) {
        if (nextline ~ /^[ \t\r]*$/) break
        gsub(/^[ \t\r]+|[ \t\r]+$/, "", nextline)
        stmt = stmt (stmt == "" ? "" : " ") nextline
      }
      next
    }
    END { flush_stmt() }
  ' "$1" 2>/dev/null || true; } | awk -v map="$names" '
    BEGIN { n = split(map, pairs, "\n"); for (i = 1; i <= n; i++) { if (split(pairs[i], kv, "=") == 2) name[kv[1]] = kv[2] } }
    {
      out = $0; pos = 1
      while (match(substr(out, pos), /relation [0-9]+/)) {
        start = pos + RSTART - 1
        oid = substr(out, start + 9, RLENGTH - 9)
        if (oid in name) out = substr(out, 1, start - 1) "relation " oid "(" name[oid] ")" substr(out, start + RLENGTH)
        pos = start + 9 + length(oid)
      }
      print out
    }' | sed -n "1,${3:-24}p"
  return 0
}

# enable_statement_logging <库> [门槛，默认 100ms]：让这个库上的会话把超过门槛的语句连同耗时写进 PG 服务端日志
# （ALTER DATABASE … SET 只影响以后连到这个库的会话；锁采样的会话连的是 mig_lock_log，不受影响）。
# compose 里实例级的 log_min_duration_statement 是 1s，不够看清几百毫秒的建索引语句。
enable_statement_logging() {
  psql postgres "alter database \"$1\" set log_min_duration_statement = '${2:-100ms}'" >/dev/null
}


# summarize_locks <库>：锁等待清单 + 重锁的持有时长 + DDL 语句的执行时长（锁清单里的关系 OID 已换成表名）
summarize_locks() {
  local db="$1" oids names
  oids=$(psql "$LOCK_LOG_DB" "select coalesce(string_agg(distinct relation::text, ','), '0') from lock_log where relation is not null")
  names=$(psql "$db" "select oid || '=' || (oid::regclass)::text from pg_class where oid in ($oids)" 2>/dev/null || true)
  {
    echo "== 锁等待（未授予的锁，按等待方分组；时长 = 采样点数 × 0.25s）=="
    psql "$LOCK_LOG_DB" "$LOCK_LINE where not granted group by pid, mode, locktype, relation, transactionid order by count(*) desc limit 30" | awk -F' \\| ' -v map="$names" 'BEGIN { n = split(map, pairs, "\n"); for (i = 1; i <= n; i++) { split(pairs[i], kv, "="); name[kv[1]] = kv[2] } } { if ($4 in name) $4 = name[$4]; print }'
    echo
    echo "== 已授予的重锁（关系锁，按持有方分组；ACCESS EXCLUSIVE / SHARE / EXCLUSIVE / SHARE ROW EXCLUSIVE，以及 CREATE INDEX CONCURRENTLY 持有的 SHARE UPDATE EXCLUSIVE）=="
    psql "$LOCK_LOG_DB" "$LOCK_LINE where granted and locktype = 'relation' and mode in ('AccessExclusiveLock', 'ShareLock', 'ExclusiveLock', 'ShareRowExclusiveLock', 'ShareUpdateExclusiveLock') group by pid, mode, locktype, relation, transactionid order by count(*) desc limit 30" | awk -F' \\| ' -v map="$names" 'BEGIN { n = split(map, pairs, "\n"); for (i = 1; i <= n; i++) { split(pairs[i], kv, "="); name[kv[1]] = kv[2] } } { if ($4 in name) $4 = name[$4]; print }'
    echo
    echo "== DDL 语句的执行时长 =="
    psql "$LOCK_LOG_DB" "select pid || ' | ' || to_char(min(at), 'HH24:MI:SS.MS') || ' ~ ' || to_char(max(at), 'HH24:MI:SS.MS') || ' | ' || round(count(*) * 0.25, 1) || 's | ' || left(min(query), 200) from lock_log where query ~* '^\s*(ALTER|CREATE|DROP|TRUNCATE|LOCK|COMMENT)' group by pid, query order by min(at) limit 40"
  } > "$OUT/locks_summary.txt"
}

# wait_for_block <目标库> <表名> <最长等待秒>：等有会话开始等这张表上的锁（看 lock_log 里未授予的关系锁），等到返回 0
wait_for_block() {
  local oid deadline=$(( $(date +%s) + $3 ))
  oid=$(psql "$1" "select ('${2}'::regclass)::oid")
  until [[ "$(psql "$LOCK_LOG_DB" "select count(*) from lock_log where not granted and locktype = 'relation' and relation = $oid")" -gt 0 ]]; do
    (( $(date +%s) < deadline )) || return 1
    sleep 1
  done
}

# wait_for_migration_stall <库> <最长等待秒>：等迁移进程的会话进入“等锁”状态并持续 3 秒以上
# （pg_stat_activity.wait_event_type = 'Lock'：等 ACCESS EXCLUSIVE、或者 CREATE INDEX CONCURRENTLY 等旧事务都是这个形态）。
# 输出 "pid | wait_event | 已等多久 | 语句"；超时返回 1。mig-holder（长事务自己）不算。
wait_for_migration_stall() {
  local deadline=$(( $(date +%s) + $2 )) row
  while :; do
    row=$(psql postgres "select pid || ' | ' || wait_event || ' | ' || (now() - state_change)::text || ' | ' || left(query, 170) from pg_stat_activity where datname = '$1' and backend_type = 'client backend' and application_name <> 'mig-holder' and wait_event_type = 'Lock' and now() - state_change > interval '3 seconds' limit 1")
    [[ -n "$row" ]] && { echo "$row"; return 0; }
    (( $(date +%s) < deadline )) || return 1
    sleep 1
  done
}

# reader_probe <库> [表，默认 log]：模拟线上的一条普通查询（statement_timeout = 5s）；被锁挡住时会超时
reader_probe() {
  local t0 out
  t0=$(now)
  out=$(docker exec "$PG_CONTAINER" psql -X -A -t -U prefect -d "$1" -c "set statement_timeout = '5s'; select count(*) from ${2:-log}" 2>&1 | tr '\n' ' ' | cut -c1-160 || true)
  echo "$out（耗时 $(elapsed "$t0" "$(now)")s）"
}

# writer_probe <库>：模拟线上往 log 表写一条日志（statement_timeout = 5s，最后回滚不留数据）；被锁挡住时会超时
writer_probe() {
  local t0 out
  t0=$(now)
  out=$(docker exec "$PG_CONTAINER" psql -X -q -A -t -U prefect -d "$1" \
    -c "begin; set local statement_timeout = '5s'; insert into log (name, level, message, \"timestamp\") values ('mig-probe', 20, 'probe', now()); rollback;" 2>&1 | tr '\n' ' ' | cut -c1-160 || true)
  echo "${out:-写入成功并回滚}（耗时 $(elapsed "$t0" "$(now)")s）"
}

# start_holder <库>：起一个“忘了提交”的只读事务（application_name = mig-holder）：读一次 log 表，
# 拿到 log 的 ACCESS SHARE 和一个旧快照后一直不提交（最多 20 分钟，由 release_holder 结束）
start_holder() {
  docker exec -i -e PGAPPNAME=mig-holder "$PG_CONTAINER" psql -X -q -U prefect -d "$1" \
    -c "begin; select count(*) from log; select pg_sleep(1200); commit;" >/dev/null 2>&1 < /dev/null &
  HOLDER=$!
}

# wait_holder <库>：等长事务真的拿到锁（进入 pg_sleep），最多 60 秒
wait_holder() {
  local deadline=$(( $(date +%s) + 60 ))
  until [[ "$(psql postgres "select count(*) from pg_stat_activity where datname = '$1' and application_name = 'mig-holder' and wait_event = 'PgSleep'")" -gt 0 ]]; do
    (( $(date +%s) < deadline )) || { log "长事务 60 秒内没有就绪"; return 1; }
    sleep 1
  done
}

# release_holder <库>：结束“忘了提交”的长事务，它的锁随之释放
release_holder() {
  psql postgres "select count(pg_terminate_backend(pid)) from pg_stat_activity where datname = '$1' and application_name = 'mig-holder' and pid <> pg_backend_pid()"
}

# wait_no_clients <库> <最长等待秒>：等库上除了自己以外的客户端会话全部退出（比如被超时掐掉、但服务端还在跑的那条语句）
wait_no_clients() {
  local deadline=$(( $(date +%s) + $2 ))
  while [[ "$(psql postgres "select count(*) from pg_stat_activity where datname = '$1' and pid <> pg_backend_pid() and backend_type = 'client backend'")" -gt 0 ]]; do
    (( $(date +%s) < deadline )) || return 1
    sleep 1
  done
}

# invalid_indexes <库>：INVALID 的索引（CREATE INDEX CONCURRENTLY 被打断留下的），没有则输出 无
invalid_indexes() {
  psql "$1" "select coalesce(string_agg(c.relname || ' on ' || t.relname, ', '), '无') from pg_index i join pg_class c on c.oid = i.indexrelid join pg_class t on t.oid = i.indrelid where not i.indisvalid"
}

# PG 服务端日志（log_lock_waits=on 时会记录每一次锁等待：谁在等、谁持锁）
save_pg_log() { docker logs "$PG_CONTAINER" > "$OUT/logs/postgres.log" 2>&1 || true; }
