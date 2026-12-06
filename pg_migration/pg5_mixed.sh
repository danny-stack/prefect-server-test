#!/usr/bin/env bash
# PG-5：Client / Worker 混跑 —— 验证“先升 Server，再升 Client / Worker”，并复现反过来的失败点。
#
#   场景 1（滚动升级中间态，旧连新）：3.6.8 的 SDK + Worker → 3.9.6 的 Server
#         * 存量：对升级前就存在的 legacy-minimal 发起 Flow Run，由 3.6.8 Worker 执行；
#         * 增量：3.6.8 SDK 新注册 Deployment 并执行；本进程直接运行 Flow；发事件；WebSocket 订阅。
#   场景 2（错误顺序，新连旧）：3.9.6 的 SDK + Worker → 3.6.8 的 Server，跑同一套检查，记录失败点和 422 报文。
# 检查逻辑在 clients/compat_check.py，每一步输出一行 PASS / FAIL。
set -Eeuo pipefail

source "$(dirname "$0")/lib.sh"
# 失败时打印是哪一行、哪条命令，免得被 set -e 静默掐掉
trap 'echo "[mig] ${BASH_SOURCE[0]##/*} 第 $LINENO 行失败：$BASH_COMMAND" >&2' ERR
experiment_dir pg5
up_postgres
stop_servers
[ -s "$SNAPSHOT" ] || { echo "缺少快照 $SNAPSHOT，请先执行 pg_migration/seed.sh" >&2; exit 1; }
SUMMARY="$OUT/pg5_summary.txt"
note() { echo "$*" | tee -a "$SUMMARY"; }
: > "$SUMMARY"

# compat <版本> <API URL> <标签>
# 先让 SDK 注册新 Deployment，再起同版本的 Worker，然后跑剩下的步骤。
compat() {
  # 分两行写：同一条 local 的参数在赋值之前就全部展开了，后面引用前面的变量在 set -u 下是 unbound
  local ver="$1" url="$2" label="$3"
  local worker="mig-worker-$ver" log="$OUT/compat_$label.log"
  log "混跑 $label：client-$ver -> $url"
  : > "$log"
  mig run --rm --no-deps -T -e PREFECT_API_URL="$url" -e SDK_TAG="$label" client-"$ver" \
    python /lab/clients/compat_check.py --steps register >> "$log" 2>&1 || true
  docker rm -f "$worker" >/dev/null 2>&1 || true
  mig run -d --no-deps --name "$worker" -e PREFECT_API_URL="$url" client-"$ver" \
    prefect worker start --pool mig-pool --type process --name "w-$label" --limit 3 >/dev/null
  sleep 8
  mig run --rm --no-deps -T -e PREFECT_API_URL="$url" -e SDK_TAG="$label" client-"$ver" \
    python /lab/clients/compat_check.py --steps run-existing,run-new,local-run,events,websocket >> "$log" 2>&1 || true
  sleep 3
  docker logs "$worker" > "$OUT/logs/worker_$label.log" 2>&1 || true
  docker rm -f "$worker" >/dev/null 2>&1 || true
  { grep -E "^(PASS|FAIL) |^客户端 SDK|^SUMMARY|^提示" "$log" || true; } | cut -c1-1100 | sed "s/^/    /" | tee -a "$SUMMARY"
  note "    Worker 日志：$(grep -c -E 'Completed|Finished' "$OUT/logs/worker_$label.log" || true) 行完成记录，$(grep -c -E 'Traceback|ERROR|status_code=4|status 4' "$OUT/logs/worker_$label.log" || true) 行报错"
  { grep -E "Traceback|ERROR|StatusError|422|validation" "$OUT/logs/worker_$label.log" || true; } | cut -c1-220 | sort | uniq -c | sort -rn | sed -n '1,6p' | sed 's/^/      /' | tee -a "$SUMMARY"
}

# ---------------------------------------------------------------- 场景 0：同版本基线
# 检查脚本（clients/compat_check.py）自身在同版本上应该全部 PASS；有了基线，混跑场景里的 FAIL 才能明确归因于版本不兼容。
for base in 368 396; do
  db=mig_pg5_base$base
  restore_db "$db"
  if [[ "$base" == 396 ]]; then
    migrate server-396 "$db" "upgrade_base$base" || { note "基线 $base：升级失败"; exit 1; }
  fi
  server=$(run_server "server-$base" "$db" PREFECT_SERVER_DATABASE_MIGRATE_ON_START=false)
  wait_ready "$server" 120
  note "基线 0（同版本 $base → $base，alembic $(alembic_rev "$db")）：检查脚本自身的对照"
  compat "$base" "$(server_url "$server")" "base$base"
  docker rm -f "$server" >/dev/null 2>&1 || true
  drop_db "$db"
  note ""
done

# ---------------------------------------------------------------- 场景 1：旧连新
restore_db mig_pg5
migrate server-396 mig_pg5 upgrade || { note "场景 1：升级失败"; key_errors "$OUT/logs/upgrade_upgrade.log" 8 | sed 's/^/    /' | tee -a "$SUMMARY"; exit 1; }
server=$(run_server server-396 mig_pg5 PREFECT_SERVER_DATABASE_MIGRATE_ON_START=false)
wait_ready "$server" 120
note "场景 1（旧连新）：3.6.8 的 SDK + Worker → 3.9.6 Server（alembic $(alembic_rev mig_pg5)）"
compat 368 "$(server_url "$server")" old_to_new
docker logs "$server" > "$OUT/logs/server_396_in_old_to_new.log" 2>&1 || true
note "    3.9.6 Server 日志里状态码 4xx/5xx 的访问记录："
{ grep -o -E '" (4[0-9]{2}|5[0-9]{2}) ' "$OUT/logs/server_396_in_old_to_new.log" | sort | uniq -c || true; } | sed 's/^/      /' | tee -a "$SUMMARY"
note "    3.9.6 Server 日志里的 Traceback：$(grep -c 'Traceback' "$OUT/logs/server_396_in_old_to_new.log" || true) 个"
docker rm -f "$server" >/dev/null 2>&1 || true
drop_db mig_pg5
note ""

# explain_new_to_old：把“新连旧”的失败原因从本次保存的日志里挑出来。只读日志文件，所以容器删掉之后也能重新生成。
# Server 日志里 uvicorn 的访问日志（带状态码那些行）被 Prefect 的日志配置压掉了，REST 层面的 4xx 要看客户端 FAIL 行里的 "HTTP 4xx …"。
explain_new_to_old() {
  local compat_log="$OUT/compat_new_to_old.log" worker_log="$OUT/logs/worker_new_to_old.log" server_log="$OUT/logs/server_368_in_new_to_old.log"
  note "    失败原因（三份日志里的关键行）："
  note "      [3.6.8 Server] 事件入站 WebSocket（/api/events/in）的握手不兼容：3.9.6 客户端第一帧发的是认证帧，3.6.8 把每一帧都当 Event 校验"
  { grep -E "site-packages/prefect/server/api/events.py.*in stream_events_in" "$server_log" | sed -E 's/^[[:space:]]+//' || true; } | sed -n '1p' | cut -c1-200 | sed 's/^/        /' | tee -a "$SUMMARY"
  { grep -E "^pydantic_core.*ValidationError|^[[:space:]]+Field required" "$server_log" | sed -E 's/^[[:space:]]+//' || true; } | awk '!seen[$0]++' | sed -n '1,5p' | cut -c1-200 | sed 's/^/        /' | tee -a "$SUMMARY"
  note "        'ERROR: Exception in ASGI application' 共 $(grep -c 'Exception in ASGI application' "$server_log" || true) 次"
  note "      [3.9.6 Worker] 提交 Flow Run 之前要先连上事件流，连不上就直接把 Run 记为 CRASHED（Task 根本没执行）："
  { grep -E "Failed to submit flow run|as crashed|Unable to authenticate|no close frame received|unexpected end of stream" "$worker_log" | sed -E 's/^[0-9:.]+ \| //' | cut -c1-260 || true; } \
    | awk '!seen[$0]++' | sed -n '1,8p' | sed 's/^/        /' | tee -a "$SUMMARY"
  note "      [3.9.6 SDK] 发事件走的是同一条 WebSocket，连不上就丢，所以 read_events 读回 0 条、订阅者收不到自己发的事件："
  { grep -E "Unable to connect to .*events/in|Service 'EventsWorker' failed" "$compat_log" | sed -E 's/^[0-9:.]+ \| //' | cut -c1-260 || true; } \
    | awk '!seen[$0]++' | sed -n '1,6p' | sed 's/^/        /' | tee -a "$SUMMARY"
  note "      版本提醒（3.9.6 客户端一连上旧 Server 就会打）："
  { grep -h -E "older version of Prefect" "$compat_log" "$worker_log" | sed -E 's/^[0-9:.]+ \| //' | cut -c1-240 || true; } \
    | awk '!seen[$0]++' | sed -n '1,2p' | sed 's/^/        /' | tee -a "$SUMMARY"
  note "    客户端 FAIL 行里带的 HTTP 4xx 报文（没有就说明失败不是 REST 校验拒绝造成的）："
  { grep -E "^FAIL " "$compat_log" | grep -o -E "HTTP 4[0-9]{2} .{0,200}" || true; } | awk '!seen[$0]++' | sed -n '1,6p' | sed 's/^/        /' | tee -a "$SUMMARY"
  note "        （没有输出 = 这几步的 FAIL 都不是 REST 返回 4xx 造成的）"
  note "    旧连新场景里 3.9.6 Server 日志的 Traceback：$(grep -c 'Traceback' "$OUT/logs/server_396_in_old_to_new.log" 2>/dev/null || true) 个"
  # 补充探针的结论：只做订阅的 3.9.6 SDK 能不能收到一条由 REST POST 进来的事件
  local probe="$OUT/logs/ws_probe_new_to_old.log"
  note "    补充探针 —— 3.9.6 SDK 只做 WebSocket 订阅，事件由 REST 直接 POST 给 3.6.8 Server：$(grep -E '^结果' "$probe" 2>/dev/null || true)"
  { grep -E "^(订阅已建立|订阅者收到|订阅者读取出错|订阅失败|REST POST)" "$probe" 2>/dev/null || true; } | sed 's/^/        /' | tee -a "$SUMMARY"
  if grep -q '^结果: 收到' "$probe" 2>/dev/null; then
    note "        → 订阅通道（events/out）本身是通的；websocket 那步 FAIL 只是因为测试事件没发出去（events/in 握手不兼容）"
  else
    note "        → 订阅通道本身也收不到，websocket 那步的 FAIL 不能只归因于 events/in"
  fi
}

# ---------------------------------------------------------------- 场景 2：新连旧
restore_db mig_pg5_old
old=$(run_server server-368 mig_pg5_old PREFECT_SERVER_DATABASE_MIGRATE_ON_START=false)
wait_ready "$old" 120
note "场景 2（新连旧）：3.9.6 的 SDK + Worker → 3.6.8 Server（alembic $(alembic_rev mig_pg5_old)）"
compat 396 "$(server_url "$old")" new_to_old
# 补充探针：WebSocket 订阅通道（events/out）本身通不通。场景 2 的 websocket 那步失败，直接原因是 3.9.6 SDK
# 发事件走 events/in（握手不兼容），测试事件根本没到 Server；这里让事件绕开 SDK —— 3.9.6 的订阅者只管订阅，
# 事件由 REST 直接 POST 给 3.6.8 Server。
mig run --rm --no-deps -T -e PREFECT_API_URL="$(server_url "$old")" client-396 python /lab/clients/ws_probe.py \
  > "$OUT/logs/ws_probe_new_to_old.log" 2>&1 || true
docker logs "$old" > "$OUT/logs/server_368_in_new_to_old.log" 2>&1 || true
docker rm -f "$old" >/dev/null 2>&1 || true
explain_new_to_old
drop_db mig_pg5_old
note ""

cat "$SUMMARY"
log "完成：$SUMMARY"
