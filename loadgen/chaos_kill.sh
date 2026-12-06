#!/usr/bin/env bash
# 场景 3：SIGKILL 强杀实验组 Server，验证 Redis 侧“转移漏水”与裁剪自愈能力。
#
# 在事件风暴进行到第 N 秒时强杀一次（默认 600s，即第 10 分钟），之后每隔 --interval 秒
# 再杀一次，共 --count 次。每次强杀后等待容器重新拉起、/api/health 恢复 200，并把时间线
# 写进 CSV，供 plot_report.py 在图上标注强杀时刻；telemetry/collector.py 会同时记录
# XLEN、ephemeral-* 消费者组数量是否在 60s 阈值后回落。
#
# 用法（先在别的终端启动 collector 和 event_storm，再运行本脚本）：
#     ./loadgen/chaos_kill.sh                                   # 10 分钟后开杀，共 3 次，间隔 3 分钟
#     ./loadgen/chaos_kill.sh --first-delay 0 --count 1          # 立刻杀 1 次（冒烟验证）
#     ./loadgen/chaos_kill.sh --container server-mem             # 对对照组做同样的强杀，作为 A/B 参照
set -euo pipefail

CONTAINER="server-redis"
COUNT=3
INTERVAL=180
FIRST_DELAY=600
HEALTH_URL="http://127.0.0.1:4201/api/health"
OUT="data/current/chaos_kills.csv"
AUTO_RESTART_WAIT=5    # 强杀后最多等多少秒让 restart 策略自动拉起容器
RECOVER_TIMEOUT=180    # 最多等多少秒 /api/health 恢复 200

usage() { sed -n '2,15p' "$0" | sed 's/^# \{0,1\}//'; exit "${1:-0}"; }

while [[ $# -gt 0 ]]; do
  case "$1" in
    --container)         CONTAINER="$2"; shift 2 ;;
    --count)             COUNT="$2"; shift 2 ;;
    --interval)          INTERVAL="$2"; shift 2 ;;
    --first-delay)       FIRST_DELAY="$2"; shift 2 ;;
    --url)               HEALTH_URL="$2"; shift 2 ;;
    --out)               OUT="$2"; shift 2 ;;
    --auto-restart-wait) AUTO_RESTART_WAIT="$2"; shift 2 ;;
    --recover-timeout)   RECOVER_TIMEOUT="$2"; shift 2 ;;
    -h|--help)           usage 0 ;;
    *) echo "未知参数: $1" >&2; usage 1 ;;
  esac
done

log() { echo "[chaos] $(date -u +%H:%M:%S) $*"; }
utc_now() { date -u +%Y-%m-%dT%H:%M:%SZ; }
is_running() { [[ "$(docker inspect -f '{{.State.Running}}' "$CONTAINER" 2>/dev/null)" == "true" ]]; }
restart_count() { docker inspect -f '{{.RestartCount}}' "$CONTAINER" 2>/dev/null || echo -1; }

for tool in docker curl; do
  command -v "$tool" >/dev/null || { echo "缺少命令: $tool" >&2; exit 1; }
done
is_running || { echo "容器 $CONTAINER 不存在或未运行" >&2; exit 1; }
[[ "$COUNT" =~ ^[0-9]+$ && "$COUNT" -ge 1 ]] || { echo "--count 必须是 >=1 的整数" >&2; exit 1; }

mkdir -p "$(dirname "$OUT")"
[[ -s "$OUT" ]] || echo "kill_seq,ts_kill,ts_recovered,downtime_s,auto_restarted,restart_count_before,restart_count_after" > "$OUT"

log "目标容器=$CONTAINER，共 $COUNT 次，间隔 ${INTERVAL}s，首次延迟 ${FIRST_DELAY}s，健康检查=$HEALTH_URL"
if (( FIRST_DELAY > 0 )); then
  log "等待 ${FIRST_DELAY}s 后执行第 1 次强杀..."
  sleep "$FIRST_DELAY"
fi

for ((seq_no = 1; seq_no <= COUNT; seq_no++)); do
  before=$(restart_count)
  ts_kill=$(utc_now)
  t_kill=$(date +%s)

  docker kill -s SIGKILL "$CONTAINER" >/dev/null
  log "第 ${seq_no}/${COUNT} 次 SIGKILL 已发出 ($ts_kill)"

  # 实测 Docker 29：restart 策略对“被 docker kill”不生效（容器停在 exited/137，
  # RestartCount 不变，与 OOMKill 触发的自动重启不同）。这里兜底等一小段时间，
  # 没自动拉起就手动 docker start 模拟 K8s 重新拉起 Pod，并把 auto_restarted=0 记进 CSV。
  auto=1
  for ((i = 0; i < AUTO_RESTART_WAIT; i++)); do
    is_running && break
    sleep 1
  done
  if ! is_running; then
    auto=0
    log "  ${AUTO_RESTART_WAIT}s 内未自动重启，手动 docker start"
    docker start "$CONTAINER" >/dev/null
  fi

  recovered=""
  deadline=$(( $(date +%s) + RECOVER_TIMEOUT ))
  while (( $(date +%s) < deadline )); do
    # --noproxy '*'：直连容器。shell 里的 no_proxy 常写成 "127.*"，curl 不认这种通配，
    # 不加的话本机探测会悄悄经过 http_proxy，停机时长就量得不准。
    if curl -sf -m 2 --noproxy '*' "$HEALTH_URL" >/dev/null 2>&1; then
      recovered=$(utc_now)
      break
    fi
    sleep 1
  done

  if [[ -n "$recovered" ]]; then
    downtime=$(( $(date +%s) - t_kill ))
    log "  已恢复: 停机 ${downtime}s（auto_restarted=$auto）"
  else
    downtime=""
    log "  ${RECOVER_TIMEOUT}s 内 $HEALTH_URL 未恢复，放弃等待"
  fi
  echo "${seq_no},${ts_kill},${recovered:-},${downtime:-},${auto},${before},$(restart_count)" >> "$OUT"

  if (( seq_no < COUNT )); then
    log "等待 ${INTERVAL}s 后执行下一次强杀..."
    sleep "$INTERVAL"
  fi
done

log "完成，时间线已写入 $OUT"
