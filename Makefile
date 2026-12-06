# 一键启动、切场景、导出报告、清理环境。运行 `make` 或 `make help` 查看全部目标。
#
# 典型流程（三个终端）：
#   make venv build up          # 准备：虚拟环境 + 镜像 + 双栈
#   终端 1: make collect        # 采集 -> data/current/metrics.csv
#   终端 2: make storm          # 场景 1（或 make churn 跑场景 2）
#   终端 3: make chaos          # 场景 3：在风暴进行中强杀实验组
#   make report                 # 出图 -> data/current/report.png + report.txt
#
# 版本升级对比（组合甲，4 组同场）与 PostgreSQL 采样：
#   make up-ab && make run-ab    # 起 A/B + 3.6.29 + 3.9.6 四组，一键跑 30 分钟调度压测并出图
#   make pg-stats                # 连续采共用 PostgreSQL 的连接数 / 事务 / WAL / 锁等待
SHELL := /bin/bash

COMPOSE          ?= docker compose
VENV             ?= .venv
PY               := $(VENV)/bin/python
IMAGE            := prefect-368-redis8-lab/prefect:3.6.8-redis0.2.11
DATA             ?= data/current
MEM_PORT         ?= 4200
MEM3629_PORT     ?= 4202
MEM396_PORT      ?= 4203
REDIS_PASSWORD   ?= lab_redis_pwd
REDIS_PORT       ?= 6379
REDIS_STACK_PORT ?= 4201
REDIS3629_STACK_PORT ?= 4204
REDIS396_STACK_PORT ?= 4205
REDIS3629_PORT    ?= 6381
REDIS396_PORT     ?= 6382
REDIS_URL        := redis://:$(REDIS_PASSWORD)@127.0.0.1:$(REDIS_PORT)/0
PG_CONTAINER     := prefect-368-redis8-lab-postgres-1
PROBE_OUT        ?= data/current

# 组合甲：C 组（server-mem-3629）与 D 组（server-mem-396）由 --profile upgrade-ab 启动
AB_CONTAINERS    := server-mem,server-redis,server-mem-3629,server-mem-396,$(PG_CONTAINER)
AB_TARGETS       := mem=http://127.0.0.1:$(MEM_PORT),redis=http://127.0.0.1:$(REDIS_STACK_PORT),mem3629=http://127.0.0.1:$(MEM3629_PORT),mem396=http://127.0.0.1:$(MEM396_PORT)

# docker-compose.yml 里的开关（${VAR:-默认值}）：命令行传入即生效，例如 make up MEM_LIMIT=512m。
# 没传时导出为空字符串，compose 的 :- 写法会回落到默认值。
export MEM_LIMIT REDIS_MAXMEMORY REDIS_PASSWORD TRIM_IDLE_THRESHOLD TRIM_EVERY DOCKET_URL MEM_PORT REDIS_STACK_PORT REDIS_PORT
export MEM3629_PORT MEM396_PORT PG_MAX_CONNECTIONS PG_SHARED_BUFFERS PROBE_OUT PROBE_WINDOW
export REDIS3629_STACK_PORT REDIS396_STACK_PORT REDIS3629_PORT REDIS396_PORT REDIS_APPENDONLY
# make run-ws-storm 的输出目录（WS_ABRUPT_RATIO / WS_HOLD / WS_PAUSE 等开关直接透传给脚本）
export WS_OUT WS_ABRUPT_RATIO WS_HOLD WS_PAUSE

# 各场景的额外参数，可在命令行覆盖，例如：make storm STORM_ARGS="--rate 300 --duration 15m"
WS_OUT           ?= data/ws-storm
STORM_ARGS       ?=
CHURN_ARGS       ?=
CHAOS_ARGS       ?=
COLLECT_ARGS     ?=
PG_STATS_ARGS    ?=
REPORT_ARGS      ?=

.PHONY: help venv build build-ab up up-ab up-redis-ab down clean purge ps logs collect collect-ab storm churn churn-ab run-ab run-redis-ab run-redis-storm run-ws-storm chaos report archive reset-data redis-cli redis-groups versions smoke config pg-stats pg-snapshot pg-diff probe-memray

help: ## 列出全部目标
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-14s\033[0m %s\n", $$1, $$2}'

# ------------------------------------------------------------ 环境

$(VENV)/.stamp: requirements.txt
	@if command -v uv >/dev/null 2>&1; then \
		uv venv $(VENV) -q && uv pip install --python $(PY) -q -r requirements.txt; \
	else \
		python3 -m venv $(VENV) && $(PY) -m pip install -q -r requirements.txt; \
	fi
	@touch $@

venv: $(VENV)/.stamp ## 创建宿主机侧的 Python 虚拟环境（压测器 / 采集器用）

build: ## 构建实验镜像（Prefect 3.6.8 + prefect-redis 0.2.11）
	$(COMPOSE) build

build-ab: ## 构建全部实验镜像，含组合乙的 3.6.29 + prefect-redis 0.2.11 和 3.9.6 + prefect-redis 0.3.2
	$(COMPOSE) --profile "*" build

versions: ## 打印实验镜像里的 Prefect / prefect-redis 版本
	docker run --rm $(IMAGE) prefect version

config: ## 校验并打印 docker-compose 的最终配置
	$(COMPOSE) config

up: ## 启动双栈并等待两个 Server 通过健康检查（可用 MEM_LIMIT=512m 等环境变量覆盖开关）
	$(COMPOSE) up -d --wait
	@echo "对照组 A（纯内存）:   http://localhost:$(MEM_PORT)   容器 server-mem"
	@echo "实验组 B（Redis 8.0）: http://localhost:$(REDIS_STACK_PORT)   容器 server-redis"

up-ab: ## 启动组合甲并等待健康检查：A/B 之外再起 C 组（3.6.29）与 D 组（3.9.6），两组都用官方镜像、不需要构建
	$(COMPOSE) --profile upgrade-ab up -d --wait
	@echo "A 组 3.6.8 纯内存:        http://localhost:$(MEM_PORT)   容器 server-mem"
	@echo "B 组 3.6.8 + Redis:       http://localhost:$(REDIS_STACK_PORT)   容器 server-redis"
	@echo "C 组 3.6.29 纯内存:       http://localhost:$(MEM3629_PORT)   容器 server-mem-3629"
	@echo "D 组 3.9.6 纯内存:        http://localhost:$(MEM396_PORT)   容器 server-mem-396"

up-redis-ab: ## 启动组合乙并等待健康检查：B + F（3.6.29 + 0.2.11）+ E（3.9.6 + 0.3.2），每组自带一个 Redis（需先 make build-ab）
	$(COMPOSE) --profile redis-ab up -d --wait
	@echo "B 组 3.6.8 + prefect-redis 0.2.11:   http://localhost:$(REDIS_STACK_PORT)   容器 server-redis"
	@echo "F 组 3.6.29 + prefect-redis 0.2.11:  http://localhost:$(REDIS3629_STACK_PORT)   容器 server-redis-3629"
	@echo "E 组 3.9.6 + prefect-redis 0.3.2:    http://localhost:$(REDIS396_STACK_PORT)   容器 server-redis-396"

# --profile "*"：带 profile 的服务（组合甲的 C / D 两组、组合乙的 F / E 两组）也要纳入，否则 down 不会删它们的容器，
# 下一次 up 看到配置没变就不重建，它们会继续连着已经删掉的 PostgreSQL。
down: ## 停止并删除容器及其匿名卷（含所有 profile 的服务；PostgreSQL / Redis 数据随之清空）
	$(COMPOSE) --profile "*" down --remove-orphans -v

ps: ## 查看容器状态
	$(COMPOSE) ps

logs: ## 跟踪日志，默认全部；make logs S=server-redis 只看实验组
	$(COMPOSE) logs -f --tail=200 $(S)

clean: down reset-data ## down + 清空本轮数据目录

purge: clean ## clean + 删除实验镜像（下次 up 会重新构建）

# ------------------------------------------------------------ 采集与压测（各自前台运行，建议分终端）

collect: $(VENV)/.stamp ## 终端 1：采集容器 RSS 与 Redis 指标 -> $(DATA)/metrics.csv（Ctrl+C 停止，或 COLLECT_ARGS="--duration 40m"）
	$(PY) telemetry/collector.py --redis-url $(REDIS_URL) --out $(DATA)/metrics.csv $(COLLECT_ARGS)

collect-ab: $(VENV)/.stamp ## 终端 1：采集组合甲的 4 个 Server 与共用的 postgres 容器 -> $(DATA)/metrics.csv
	$(PY) telemetry/collector.py --redis-url $(REDIS_URL) --containers $(AB_CONTAINERS) --out $(DATA)/metrics.csv $(COLLECT_ARGS)

pg-stats: $(VENV)/.stamp ## 连续采共用 PostgreSQL 的连接数 / 事务 / WAL / 锁等待 -> $(DATA)/pg_stats.csv（PG_STATS_ARGS="--duration 35m"）
	$(PY) telemetry/pg_stats.py sample --psql "docker exec -i $(PG_CONTAINER) psql -U prefect -d postgres" --out $(DATA)/pg_stats.csv $(PG_STATS_ARGS)

pg-snapshot: $(VENV)/.stamp ## PostgreSQL 统计快照 -> $(OUT)：make pg-snapshot DB=prefect_mem OUT=data/current/pg_before.json LABEL=3.6.8
	@test -n "$(DB)" && test -n "$(OUT)" || { echo "用法: make pg-snapshot DB=<库名> OUT=<json 路径> [LABEL=<备注>]"; exit 1; }
	$(PY) telemetry/pg_stats.py snapshot --psql "docker exec -i $(PG_CONTAINER) psql -U prefect -d $(DB)" --label "$(LABEL)" --out $(OUT) $(PG_STATS_ARGS)

pg-diff: $(VENV)/.stamp ## 两次快照做差 -> 文字表 + CSV：make pg-diff BEFORE=... AFTER=... OUT=data/current/pg_write_amp.csv
	@test -n "$(BEFORE)" && test -n "$(AFTER)" || { echo "用法: make pg-diff BEFORE=<json> AFTER=<json> [OUT=<csv>]"; exit 1; }
	$(PY) telemetry/pg_stats.py diff $(BEFORE) $(AFTER) $(if $(OUT),--out $(OUT),)

storm: $(VENV)/.stamp ## 终端 2：场景 1 事件风暴 + WebSocket 闪断 -> $(DATA)/event_storm.csv（默认 200 ev/s、20 分钟）
	$(PY) loadgen/event_storm.py --out $(DATA)/event_storm.csv $(STORM_ARGS)

churn: $(VENV)/.stamp ## 终端 2：场景 2 空壳 Deployment + 心跳 -> $(DATA)/deployment_churn.csv（默认 300 个、30 分钟）
	$(PY) loadgen/deployment_churn.py --out $(DATA)/deployment_churn.csv $(CHURN_ARGS)

churn-ab: $(VENV)/.stamp ## 终端 2：对组合甲的 4 个 Server 同时做调度压测（3000 个 Deployment、注册并发 10、30 分钟）
	$(PY) loadgen/deployment_churn.py --servers $(AB_TARGETS) --deployments 3000 --create-concurrency 10 --duration 30m --out $(DATA)/deployment_churn.csv $(CHURN_ARGS)

run-ab: $(VENV)/.stamp ## 组合甲一键编排（约 35 分钟，需先 make up-ab）：3000 个 Deployment × 30 分钟，采集 + PG 采样 + 压测 + 出图 -> $(DATA)
	./scripts/run_churn.sh --data $(DATA) --servers $(AB_TARGETS) --containers $(AB_CONTAINERS) \
	  --deployments 3000 --create-concurrency 10 --duration 30m \
	  --title "Prefect upgrade, combo A: 3.6.8 in-memory (A) vs 3.6.8 + Redis (B) vs 3.6.29 (C) vs 3.9.6 (D), 3000 deployments"

run-redis-ab: $(VENV)/.stamp ## 组合乙一键编排（约 55 分钟，需先 make build-ab && REDIS_APPENDONLY=yes make up-redis-ab）：30 分钟调度压测 + 三段风暴 + 故障注入 -> $(DATA)
	./scripts/run_redis_ab.sh --data $(DATA)

run-redis-storm: $(VENV)/.stamp ## 组合乙的纯风暴对照（约 16 分钟，需先 make down && REDIS_APPENDONLY=yes make up-redis-ab）：空栈上 200 ev/s 量 p95、1000 ev/s 量过载 -> $(DATA)
	./scripts/run_redis_storm.sh --data $(DATA)

run-ws-storm: $(VENV)/.stamp ## 复现 3.9.6 的事件订阅问题（约 5 分钟）：纯内存 3.6.8 vs 3.9.6 各起一个空栈，200 ev/s + 5 个 WebSocket 订阅者，一半异常断开 -> $(WS_OUT)
	./scripts/ws_storm.sh

chaos: ## 终端 3：场景 3 强杀实验组 -> $(DATA)/chaos_kills.csv（默认 10 分钟后开杀，共 3 次、间隔 3 分钟）
	./loadgen/chaos_kill.sh --url http://127.0.0.1:$(REDIS_STACK_PORT)/api/health --out $(DATA)/chaos_kills.csv $(CHAOS_ARGS)

report: $(VENV)/.stamp ## 汇总 $(DATA) 下的全部 CSV -> report.png + report.txt（REPORT_ARGS="--title '...'"）
	$(PY) telemetry/plot_report.py --metrics $(DATA)/metrics.csv --events $(DATA)/event_storm.csv --churn $(DATA)/deployment_churn.csv --chaos $(DATA)/chaos_kills.csv --out $(DATA)/report.png $(REPORT_ARGS)

reset-data: ## 清空本轮数据目录 $(DATA)（每轮实验开始前执行）
	rm -rf $(DATA) && mkdir -p $(DATA)

archive: ## 归档本轮数据：make archive NAME=run1 -> data/run1
	@test -n "$(NAME)" || { echo "用法: make archive NAME=<名称>"; exit 1; }
	mv $(DATA) data/$(NAME)
	@echo "已归档到 data/$(NAME)（可执行 make reset-data 开始下一轮）"

smoke: $(VENV)/.stamp ## 端到端冒烟（约 4 分钟）：双栈 -> 采集 3.5 分钟 -> 事件风暴 2 分钟（含 1 次强杀）+ 20 个空壳 Deployment -> 出图
	@set -euo pipefail; \
	$(COMPOSE) up -d --wait; \
	$(PY) telemetry/collector.py --duration 210s --redis-url $(REDIS_URL) --out $(DATA)/metrics.csv --quiet & \
	collector=$$!; \
	sleep 10; \
	$(PY) loadgen/event_storm.py --duration 120s --rate 50 --out $(DATA)/event_storm.csv --quiet & \
	storm=$$!; \
	./loadgen/chaos_kill.sh --first-delay 20 --count 1 --url http://127.0.0.1:$(REDIS_STACK_PORT)/api/health --out $(DATA)/chaos_kills.csv & \
	chaos=$$!; \
	$(PY) loadgen/deployment_churn.py --deployments 20 --workers 5 --duration 60s --out $(DATA)/deployment_churn.csv --quiet; \
	failed=0; \
	for job in collector storm chaos; do \
		wait "$${!job}" || { echo "smoke: $$job 以状态 $$? 退出"; failed=1; }; \
	done; \
	[ "$$failed" -eq 0 ] || exit 1; \
	$(PY) telemetry/plot_report.py --metrics $(DATA)/metrics.csv --events $(DATA)/event_storm.csv --churn $(DATA)/deployment_churn.csv --chaos $(DATA)/chaos_kills.csv --out $(DATA)/report.png

probe-memray: ## 阶段 0：在 server-mem（3.6.8）进程内用 memray 抓调度负载下的内存增长堆栈（约 15 分钟，PROBE_OUT=data/probe-memray）
	PROBE_OUT=$(PROBE_OUT) ./telemetry/probe_memray.sh

# ------------------------------------------------------------ 排查

redis-cli: ## 进入实验组 Redis 的交互式命令行
	$(COMPOSE) exec redis redis-cli -a $(REDIS_PASSWORD) --no-auth-warning

redis-groups: ## 查看 events 流的水位 / 消费者组，以及 Docket 所在 DB 1 的键数
	@echo "XLEN events:"; $(COMPOSE) exec -T redis redis-cli -a $(REDIS_PASSWORD) --no-auth-warning XLEN events
	@echo "XINFO GROUPS events:"; $(COMPOSE) exec -T redis redis-cli -a $(REDIS_PASSWORD) --no-auth-warning XINFO GROUPS events
	@echo "DBSIZE db1 (Docket):"; $(COMPOSE) exec -T redis redis-cli -a $(REDIS_PASSWORD) --no-auth-warning -n 1 DBSIZE
