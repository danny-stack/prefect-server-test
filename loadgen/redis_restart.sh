#!/usr/bin/env bash
# 故障注入：把 Redis 容器停 DOWN 秒再拉起（模拟 Redis 短暂不可用），时间线写进 CSV，
# 供 plot_report.py 在图上标注；断连期间 Server 的行为看 collector 的 Redis 指标和 Server 日志。
#
# 用法（先在别的终端启动 collector 和事件风暴，再运行本脚本）：
#     ./loadgen/redis_restart.sh                                   # 10 分钟后把 redis 停 15 秒
#     ./loadgen/redis_restart.sh --first-delay 0 --down 20 redis-3629 redis-396
# 传多个容器时先全部停掉、再全部拉起，算同一次断连。
#
# 注意：Redis 默认不持久化（--save ""），停了再起数据就清空了（流、消费组、Docket 的运行记录全没）。
# 要演练“重启之后数据还在”，起栈时带上 REDIS_APPENDONLY=yes。
set -euo pipefail

DOWN=15
FIRST_DELAY=600
OUT="data/current/redis_restarts.csv"
PASSWORD="${REDIS_PASSWORD:-lab_redis_pwd}"
RECOVER_TIMEOUT=120    # 最多等多少秒 Redis 重新应答 PING

usage() { sed -n '2,15p' "$0" | sed 's/^# \{0,1\}//'; exit "${1:-0}"; }
containers=()
while [[ $# -gt 0 ]]; do
  case "$1" in
    --container)    containers+=("$2"); shift 2 ;;
    --down)         DOWN="$2"; shift 2 ;;
    --first-delay)  FIRST_DELAY="$2"; shift 2 ;;
    --password)     PASSWORD="$2"; shift 2 ;;
    --out)          OUT="$2"; shift 2 ;;
    --recover-timeout) RECOVER_TIMEOUT="$2"; shift 2 ;;
    -h|--help)      usage 0 ;;
    -*)             echo "未知参数: $1" >&2; usage 1 ;;
    *)              containers+=("$1"); shift ;;
  esac
done
((${#containers[@]})) || { echo "需要至少给一个 Redis 容器名" >&2; exit 1; }
[[ "$DOWN" =~ ^[0-9]+$ && "$DOWN" -ge 1 ]] || { echo "--down 必须是 >=1 的整数" >&2; exit 1; }
[[ "$FIRST_DELAY" =~ ^[0-9]+$ ]] || { echo "--first-delay 必须是整数" >&2; exit 1; }

log() { echo "[redis-restart] $(date -u +%H:%M:%S) $*"; }
utc_now() { date -u +%Y-%m-%dT%H:%M:%SZ; }
is_up() { docker exec "$1" redis-cli -a "$PASSWORD" --no-auth-warning ping 2>/dev/null | grep -q PONG; }

for container in "${containers[@]}"; do
  [[ "$(docker inspect -f '{{.State.Running}}' "$container" 2>/dev/null)" == true ]] \
    || { echo "Redis 容器 $container 不存在或未运行" >&2; exit 1; }
done

mkdir -p "$(dirname "$OUT")"
[[ -s "$OUT" ]] || echo "container,ts_down,ts_up,down_s,db0_keys_after,docket_keys_after" > "$OUT"

log "目标 ${containers[*]}，停 ${DOWN}s，首次延迟 ${FIRST_DELAY}s"
if (( FIRST_DELAY > 0 )); then
  log "等待 ${FIRST_DELAY}s……"
  sleep "$FIRST_DELAY"
fi

ts_down=$(utc_now)
t_down=$(date +%s)
for container in "${containers[@]}"; do
  docker stop -t 30 "$container" >/dev/null
done
log "已停止 ${containers[*]} ($ts_down)，等 ${DOWN}s"
sleep "$DOWN"
for container in "${containers[@]}"; do
  docker start "$container" >/dev/null
done

for container in "${containers[@]}"; do
  deadline=$(( $(date +%s) + RECOVER_TIMEOUT ))
  until is_up "$container"; do
    (( $(date +%s) < deadline )) || { log "$container 在 ${RECOVER_TIMEOUT}s 内没有恢复 PING"; break; }
    sleep 0.5
  done
  db0=$(docker exec "$container" redis-cli -a "$PASSWORD" --no-auth-warning -n 0 dbsize 2>/dev/null || echo "")
  docket=$(docker exec "$container" redis-cli -a "$PASSWORD" --no-auth-warning -n 1 dbsize 2>/dev/null || echo "")
  echo "$container,$ts_down,$(utc_now),$(( $(date +%s) - t_down )),$db0,$docket" >> "$OUT"
  log "$container 已恢复 PING：DB 0 键数 $db0，Docket（DB 1）键数 $docket，离开 ${DOWN}s，到恢复共 $(( $(date +%s) - t_down ))s"
done
log "完成，时间线已写入 $OUT"
