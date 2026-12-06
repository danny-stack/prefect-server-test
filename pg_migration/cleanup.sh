#!/usr/bin/env bash
# 清掉迁移演练的 compose 项目：容器、网络、数据卷（PostgreSQL 里的东西一并清空）。
# snapshots/baseline_368.dump 和 data/pg-migration/ 下的实验输出会保留。
set -uo pipefail

source "$(dirname "$0")/lib.sh"
stop_servers
mig down --remove-orphans -v
docker rm -f pg-migration-13 >/dev/null 2>&1 || true
docker network rm "${PROJECT}_default" >/dev/null 2>&1 || true
log "已清理项目 $PROJECT；快照 $SNAPSHOT（$(du -h "$SNAPSHOT" 2>/dev/null | cut -f1 || echo 不存在)）保留"
