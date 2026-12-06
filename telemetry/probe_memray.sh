#!/usr/bin/env bash
# 阶段 0 探针：在 server-mem（3.6.8）进程内用 memray 抓调度负载下的内存增长堆栈。
#
# 用 docker/profiler-compose.yml 把 server-mem 换成带 memray 的镜像（只起 server-mem 和 postgres），
# 按 PROBE_WINDOW 秒分窗口跟踪；压测结束后优雅停掉 server-mem，让进行中的窗口也落盘，
# 再用 telemetry/memray_report.py 解读 dump。结束时 server-mem 保持停止状态，下一次 make up 会换回常规镜像。
#
#     ./telemetry/probe_memray.sh                        # 3000 个 Deployment，心跳 10 分钟
#     PROBE_OUT=data/probe-memray ./telemetry/probe_memray.sh
#
# 环境变量：
#   MEM_LIMIT     server-mem 的内存上限（默认 512m）
#   PROBE_WINDOW  跟踪窗口长度，秒（默认 60）
#   PROBE_SKIP    进程启动后先不跟踪多少秒（默认 0）；PROBE_SKIP=300 PROBE_WINDOW=9999 即“预热后的净增长”视图
#   PROBE_MEM_SAMPLE=1  额外每 10 秒记一行进程内存拆解（RSS / Python 堆 / glibc 堆），进 $PROBE_OUT/memray/mem_sample.csv
#   PROBE_MEMRAY_NATIVE=1  连 C 扩展的原生分配一起跟踪（开销更大；用来解释 RSS 里 Python 对象之外的部分）
#   PROBE_OUT     数据目录（默认 data/current）；dump 在 $PROBE_OUT/memray/
#   CHURN_ARGS    deployment_churn.py 的参数（默认 "--deployments 3000 --create-concurrency 24 --duration 10m"）
#   PROBE_TAIL    压测结束后继续采样的时长，秒（默认 60）
#   MEM_PORT      server-mem 的宿主机端口（默认 4200）
set -euo pipefail

cd "$(dirname "$0")/.."
MEM_LIMIT="${MEM_LIMIT:-512m}"
PROBE_WINDOW="${PROBE_WINDOW:-60}"
PROBE_SKIP="${PROBE_SKIP:-0}"
PROBE_MEM_SAMPLE="${PROBE_MEM_SAMPLE:-0}"
PROBE_MEMRAY_NATIVE="${PROBE_MEMRAY_NATIVE:-0}"
PROBE_OUT="${PROBE_OUT:-data/current}"
CHURN_ARGS="${CHURN_ARGS:---deployments 3000 --create-concurrency 24 --duration 10m}"
PROBE_TAIL="${PROBE_TAIL:-60}"
MEM_PORT="${MEM_PORT:-4200}"
PROFILER_IMAGE=prefect-368-redis8-lab/prefect:3.6.8-memray
COMPOSE=(docker compose -f docker-compose.yml -f docker/profiler-compose.yml)
PY=.venv/bin/python

log() { echo "[probe] $(date -u +%FT%TZ) $*"; }
# 容器里写出来的文件归 root 所有，交还给当前用户，之后才好归档和删除
give_back() {
  docker run --rm -v "$PWD/$1:/work" --entrypoint chown "$PROFILER_IMAGE" -R "$(id -u):$(id -g)" /work >/dev/null
}

[ -x "$PY" ] || { echo "缺少宿主机虚拟环境，请先执行 make venv" >&2; exit 1; }
docker image inspect prefect-368-redis8-lab/prefect:3.6.8-redis0.2.11 >/dev/null 2>&1 \
  || { echo "缺少实验室镜像，请先执行 make build" >&2; exit 1; }

mkdir -p "$PROBE_OUT/logs"
# manifest 是追加写的，上一轮的 dump 不能留
rm -rf "$PROBE_OUT/memray" && mkdir -p "$PROBE_OUT/memray"
{
  echo "date_utc=$(date -u +%FT%TZ)"
  echo "server-mem memray: image=$PROFILER_IMAGE MEM_LIMIT=$MEM_LIMIT window=${PROBE_WINDOW}s skip=${PROBE_SKIP}s"
  echo "CHURN_ARGS=$CHURN_ARGS"
} > "$PROBE_OUT/params.txt"

log "起栈：server-mem 换成 profiler 镜像（MEM_LIMIT=$MEM_LIMIT，窗口 ${PROBE_WINDOW}s）"
sample_path=""
(( PROBE_MEM_SAMPLE )) && sample_path=/dumps/mem_sample.csv
MEM_LIMIT="$MEM_LIMIT" PROBE_WINDOW="$PROBE_WINDOW" PROBE_SKIP="$PROBE_SKIP" PROBE_OUT="$PROBE_OUT/memray" \
  PROBE_MEM_SAMPLE_PATH="$sample_path" PROBE_MEMRAY_NATIVE="$PROBE_MEMRAY_NATIVE" \
  "${COMPOSE[@]}" up -d --build --wait server-mem > "$PROBE_OUT/logs/up.log" 2>&1

"$PY" telemetry/collector.py --no-redis --containers server-mem --out "$PROBE_OUT/metrics.csv" \
  > "$PROBE_OUT/logs/collector.log" 2>&1 &
collector=$!
sleep 15
log "开始压测：deployment_churn.py $CHURN_ARGS"
"$PY" loadgen/deployment_churn.py --servers "mem=http://127.0.0.1:$MEM_PORT" \
  --out "$PROBE_OUT/deployment_churn.csv" $CHURN_ARGS > "$PROBE_OUT/logs/churn.log" 2>&1 \
  || log "警告：deployment_churn 以状态 $? 退出"
sleep "$PROBE_TAIL"
kill -TERM "$collector" 2>/dev/null || true
wait "$collector" 2>/dev/null || true
log "采集结束"

# SIGTERM -> 启动器先停跟踪、把进行中的窗口落盘 -> uvicorn 优雅退出。启动器在落盘 60s 后会自己强制退出，
# 这里的超时只是兜底，要留得比它长，免得 dump 被截断
log "优雅停止 server-mem，等待最后一个窗口落盘"
"${COMPOSE[@]}" stop -t 300 server-mem >> "$PROBE_OUT/logs/up.log" 2>&1
docker logs server-mem > "$PROBE_OUT/logs/server-mem.log" 2>&1 || true
grep -E "memray_launch" "$PROBE_OUT/logs/server-mem.log" > "$PROBE_OUT/logs/memray_launch.log" || true
tail -n 3 "$PROBE_OUT/logs/memray_launch.log" || true
exit_code=$(docker inspect -f '{{.State.ExitCode}}' server-mem 2>/dev/null || echo "?")
[ "$exit_code" = 0 ] || log "警告：server-mem 的退出码是 $exit_code（137 = 被 SIGKILL，进行中的窗口可能没落盘；0 才是先落盘再正常停机）"

if [ -s "$PROBE_OUT/memray/windows.jsonl" ]; then
  log "解读 dump"
  docker run --rm -v "$PWD/$PROBE_OUT/memray:/dumps" -v "$PWD/telemetry:/profiler:ro" \
    --entrypoint python "$PROFILER_IMAGE" /profiler/memray_report.py /dumps --out /dumps/memray_report.txt
  # 每个跑满的窗口出一张可下钻的火焰图
  for dump in "$PROBE_OUT"/memray/window_*.bin; do
    docker run --rm -v "$PWD/$PROBE_OUT/memray:/dumps" --entrypoint memray "$PROFILER_IMAGE" \
      flamegraph "/dumps/$(basename "$dump" .bin).bin" -o "/dumps/$(basename "$dump" .bin).html" \
      --no-web --force >/dev/null 2>&1 || log "警告：$(basename "$dump") 的火焰图生成失败（可能是不完整的收尾窗口）"
  done
  give_back "$PROBE_OUT/memray"
  cat "$PROBE_OUT/memray/memray_report.txt"
else
  log "没有跟踪窗口（PROBE_SKIP 大于运行时长时就是这样），跳过 dump 解读"
fi
if [ -s "$PROBE_OUT/memray/mem_sample.csv" ]; then
  give_back "$PROBE_OUT/memray"
  log "进程内存拆解（mem_sample.csv）：每隔 2 分钟一行"
  "$PY" - "$PROBE_OUT/memray/mem_sample.csv" <<'PYEOF'
import sys
import pandas as pd

sample = pd.read_csv(sys.argv[1]).set_index("elapsed_s")
print(sample.iloc[::12].to_string())
print("末值 − 第 60 秒：", (sample.iloc[-1] - sample[sample.index >= 60].iloc[0]).round(1).to_dict())
PYEOF
fi

"$PY" telemetry/plot_report.py --metrics "$PROBE_OUT/metrics.csv" --events /nonexistent \
  --churn "$PROBE_OUT/deployment_churn.csv" --chaos /nonexistent --out "$PROBE_OUT/report.png" \
  --title "Stage 0 probe: Prefect 3.6.8 in-memory under memray, 3000 deployments, $MEM_LIMIT limit" \
  > "$PROBE_OUT/logs/report.log" 2>&1 || log "警告：出图失败，见 $PROBE_OUT/logs/report.log"

log "完成：数据在 $PROBE_OUT（server-mem 已停止，下一次 make up 会换回常规镜像）"
