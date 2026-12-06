#!/usr/bin/env bash
# 依次跑 PG-1 ～ PG-5。每个实验自己的输出在 data/pg-migration/<实验名>/，
# 标准输出在 data/pg-migration/<实验名>.out。需要先有快照（pg_migration/seed.sh）。
set -uo pipefail

source "$(dirname "$0")/lib.sh"
[ -s "$SNAPSHOT" ] || { echo "缺少快照 $SNAPSHOT，请先执行 pg_migration/seed.sh" >&2; exit 1; }
mkdir -p "$OUT_ROOT"

status=0
for experiment in "${@:-pg1_permissions pg2_upgrade pg3_concurrent pg4_rollback pg5_mixed}"; do
  log "==== $experiment ===="
  if "$MIG_ROOT/$experiment.sh" > "$OUT_ROOT/$experiment.out" 2>&1; then
    log "$experiment 完成：$OUT_ROOT/$experiment.out"
  else
    log "$experiment 以状态 $? 结束（脚本内部失败，见 $OUT_ROOT/$experiment.out）"
    status=1
  fi
done
exit "$status"
