# 一键启动、切场景、导出报告、清理环境。运行 `make` 或 `make help` 查看全部目标。
#
# 典型流程（三个终端）：
#   make venv build up          # 准备：虚拟环境 + 镜像 + 双栈
#   终端 1: make collect        # 采集 -> data/current/metrics.csv
#   终端 2: make storm          # 场景 1（或 make churn 跑场景 2）
#   终端 3: make chaos          # 场景 3：在风暴进行中强杀实验组
#   make report                 # 出图 -> data/current/report.png + report.txt
SHELL := /bin/bash

COMPOSE          ?= docker compose
VENV             ?= .venv
PY               := $(VENV)/bin/python
IMAGE            := prefect-368-redis8-lab/prefect:3.6.8-redis0.2.11
DATA             ?= data/current
MEM_PORT         ?= 4200
REDIS_PASSWORD   ?= lab_redis_pwd
REDIS_PORT       ?= 6379
REDIS_STACK_PORT ?= 4201
REDIS_URL        := redis://:$(REDIS_PASSWORD)@127.0.0.1:$(REDIS_PORT)/0

# docker-compose.yml 里的开关（${VAR:-默认值}）：命令行传入即生效，例如 make up MEM_LIMIT=512m。
# 没传时导出为空字符串，compose 的 :- 写法会回落到默认值。
export MEM_LIMIT REDIS_MAXMEMORY REDIS_PASSWORD TRIM_IDLE_THRESHOLD TRIM_EVERY DOCKET_URL MEM_PORT REDIS_STACK_PORT REDIS_PORT

# 各场景的额外参数，可在命令行覆盖，例如：make storm STORM_ARGS="--rate 300 --duration 15m"
STORM_ARGS       ?=
CHURN_ARGS       ?=
CHAOS_ARGS       ?=
COLLECT_ARGS     ?=

.PHONY: help venv build up down clean purge ps logs collect storm churn chaos report archive reset-data redis-cli redis-groups versions smoke config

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

versions: ## 打印实验镜像里的 Prefect / prefect-redis 版本
	docker run --rm $(IMAGE) prefect version

config: ## 校验并打印 docker-compose 的最终配置
	$(COMPOSE) config

up: ## 启动双栈并等待两个 Server 通过健康检查（可用 MEM_LIMIT=512m 等环境变量覆盖开关）
	$(COMPOSE) up -d --wait
	@echo "对照组 A（纯内存）:   http://localhost:$(MEM_PORT)   容器 server-mem"
	@echo "实验组 B（Redis 8.0）: http://localhost:$(REDIS_STACK_PORT)   容器 server-redis"

down: ## 停止并删除容器及其匿名卷（PostgreSQL / Redis 数据随之清空）
	$(COMPOSE) down --remove-orphans -v

ps: ## 查看容器状态
	$(COMPOSE) ps

logs: ## 跟踪日志，默认全部；make logs S=server-redis 只看实验组
	$(COMPOSE) logs -f --tail=200 $(S)

clean: down reset-data ## down + 清空本轮数据目录

purge: clean ## clean + 删除实验镜像（下次 up 会重新构建）

# ------------------------------------------------------------ 采集与压测（各自前台运行，建议分终端）

collect: $(VENV)/.stamp ## 终端 1：采集容器 RSS 与 Redis 指标 -> $(DATA)/metrics.csv（Ctrl+C 停止，或 COLLECT_ARGS="--duration 40m"）
	$(PY) telemetry/collector.py --redis-url $(REDIS_URL) --out $(DATA)/metrics.csv $(COLLECT_ARGS)

storm: $(VENV)/.stamp ## 终端 2：场景 1 事件风暴 + WebSocket 闪断 -> $(DATA)/event_storm.csv（默认 200 ev/s、20 分钟）
	$(PY) loadgen/event_storm.py --out $(DATA)/event_storm.csv $(STORM_ARGS)

churn: $(VENV)/.stamp ## 终端 2：场景 2 空壳 Deployment + 心跳 -> $(DATA)/deployment_churn.csv（默认 300 个、30 分钟）
	$(PY) loadgen/deployment_churn.py --out $(DATA)/deployment_churn.csv $(CHURN_ARGS)

chaos: ## 终端 3：场景 3 强杀实验组 -> $(DATA)/chaos_kills.csv（默认 10 分钟后开杀，共 3 次、间隔 3 分钟）
	./loadgen/chaos_kill.sh --url http://127.0.0.1:$(REDIS_STACK_PORT)/api/health --out $(DATA)/chaos_kills.csv $(CHAOS_ARGS)

report: $(VENV)/.stamp ## 汇总 $(DATA) 下的全部 CSV -> report.png + report.txt
	$(PY) telemetry/plot_report.py --metrics $(DATA)/metrics.csv --events $(DATA)/event_storm.csv --churn $(DATA)/deployment_churn.csv --chaos $(DATA)/chaos_kills.csv --out $(DATA)/report.png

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

# ------------------------------------------------------------ 排查

redis-cli: ## 进入实验组 Redis 的交互式命令行
	$(COMPOSE) exec redis redis-cli -a $(REDIS_PASSWORD) --no-auth-warning

redis-groups: ## 查看 events 流的水位 / 消费者组，以及 Docket 所在 DB 1 的键数
	@echo "XLEN events:"; $(COMPOSE) exec -T redis redis-cli -a $(REDIS_PASSWORD) --no-auth-warning XLEN events
	@echo "XINFO GROUPS events:"; $(COMPOSE) exec -T redis redis-cli -a $(REDIS_PASSWORD) --no-auth-warning XINFO GROUPS events
	@echo "DBSIZE db1 (Docket):"; $(COMPOSE) exec -T redis redis-cli -a $(REDIS_PASSWORD) --no-auth-warning -n 1 DBSIZE
