# prefect-368-redis8-lab

把 Prefect 3.6.8 Server 的内存问题压缩到 30 分钟内观察，并给出**可量化的对照证据**，用来判断“线上 Server 跑一段时间后内存爆掉，
该怎么办”。最初是对照组 A（纯内存）vs 实验组 B（Redis 8.0）；2026-12-06 起加入版本升级对照组：3.6.29 和 3.9.6 各有纯内存、
+ Redis 两组。各 Server 使用相同的容器内存上限、各自的 PostgreSQL 库；统一压测器向各侧注入**逐字节相同**的事件与调度流量，
采集器同步记录容器 RSS 与 Redis 内部指标。

> **2026-12-06 升级实验的结论**（详见[版本升级对比](#版本升级对比2026-12-06)）
>
> - **只升级版本就能让曲线走平，不需要为了内存去引入 Redis。** 同样是 3000 个每分钟 Cron 的空壳 Deployment，
>   3.6.29 和 3.9.6 的纯内存在第 10 分钟后走平（后 50% 斜率 +0.10 / +0.09 MB/min），和 3.6.8 + Redis 的参照组（+0.33）
>   是同一水平；只有 3.6.8 纯内存一直在涨（+2.34 MB/min，37 分钟 +112 MB），320 MiB 上限下又被 OOM Kill 了一次。
>   新版本刚启动时的底噪高 15～30 MB，但封顶（第 5 分钟时 242～264 MB，之后不再往上走）。
> - **根因是 3.6.8 依赖的 pydocket 0.16**（进程内 Docket 的 Lua 脚本路径，`docket/_redis.py` 的 `patched_eval`）。
>   不带 Scheduler、只反复执行 `EVALSHA` 的隔离基准就能复现：24 万次调用 RSS 从 45 MB 涨到 89～94 MB，
>   换成 3.6.29 的 pydocket 0.19 则纹丝不动。而且不是活着的对象在累积：Python 堆的峰值在稳态下不再被突破，
>   涨的一半是分配器留着没还的空闲内存。3.9.6 换成了 burner-redis，同样不变。
> - **新版本 + Redis（组合乙）在调度负载下同样走平**，但暴露了一个和版本无关的风险：调度负载和事件风暴叠加时，
>   事件消费者跟不上，200 ev/s 就能把 Redis 推向 maxmemory；1000 ev/s 下 1 分半写满，之后只要调度负载还在，
>   十几万条积压就一直排不掉。
> - **3.9.6 有一个和内存无关的严重问题：事件订阅者异常断开（不发 close 帧）后，Server 会留下一个坏订阅，每来一条新事件就往
>   死连接里写一次。** 订阅者一多，事件循环被占满：纯内存 3.9.6 在 200 ev/s + 5 个订阅者下 35 秒内 POST 延迟的中位数到 5～7 秒，
>   Scheduler 的后台任务开始超时，停压后不自愈。订阅者正常关闭或保持长连接时完全正常；同样的压测下 3.6.8 没有这个问题
>   （3.6.29 只在较轻的负载下验证过：纯内存 50 ev/s + 2 个订阅者、带 Redis 200 ev/s + 5 个订阅者，都没有异常）。
>   **要升到 3.9.6，先在预发环境里验证这一条；验证不了就先停在 3.6.29。**
> - **迁移演练**（3.6.8 → 3.9.6）：4.8 GB 的库 16.5 秒迁完且不挡读写；回滚 RTO 48 秒；只能先升 Server 再升 Client / Worker；
>   多副本不要各自自动迁移。结论和 Runbook 见 [pg_migration/README.md](pg_migration/README.md)。

> **2026-12-05 实测后的现状（详见[实测结论](#实测结论2026-12-05)）**
>
> - 默认参数下两个场景的对照组都**不会** OOM，原设计里“事件风暴让对照组线性攀升”的假设不成立：
>   200 ev/s 压 20 分钟对照组只涨 10 MB，放大 5 倍也持平。
> - 真正让对照组涨的是**调度**：3000 个每分钟 Cron 的空壳 Deployment 下，对照组以 +6～12 MB/min 攀升。
>   把内存上限压到 `MEM_LIMIT=320m` 后，对照组在 24 分钟内被 OOM Kill 2 次，实验组同条件下不 OOM。
> - 事件速率放大到 1000 ev/s 时实验组会把 Redis 写满并持续拒写，这是迁移要权衡的风险（实测结论第 4 条）。
> - 进程内 Docket 和内存消息层各贡献一部分增长，只迁 Docket 不够（实测结论第 7 条）。
> - 以上只对 Prefect 3.6.8 + prefect-redis 0.2.11 和本机的合成负载成立；线上泄漏的真实原因仍未确认。

## 架构

| 容器 | 角色 | 关键配置 |
| --- | --- | --- |
| `server-mem` | 对照组 A：Prefect 3.6.8 默认内存模式 | In-Memory Broker + `memory://` Docket，库 `prefect_mem`，宿主机 `4200` |
| `server-redis` | 实验组 B：Prefect 3.6.8 + prefect-redis 0.2.11 | Redis DB 0 事件总线 / DB 1 Docket，库 `prefect_redis`，宿主机 `4201` |
| `server-mem-3629` | C 组：3.6.29 纯内存（组合甲，`--profile upgrade-ab`） | 官方镜像，库 `prefect_3629`，宿主机 `4202` |
| `server-mem-396` | D 组：3.9.6 纯内存（组合甲） | 官方镜像，库 `prefect_396`，宿主机 `4203` |
| `server-redis-3629` | F 组：3.6.29 + prefect-redis 0.2.11（组合乙，`--profile redis-ab`） | 自带 `redis-3629`，库 `prefect_redis_3629`，宿主机 `4204` |
| `server-redis-396` | E 组：3.9.6 + prefect-redis 0.3.2（组合乙） | 自带 `redis-396`，库 `prefect_redis_396`，宿主机 `4205` |
| `postgres` | `postgres:16-alpine` | 首次启动自动建上面 6 个库；`max_connections=300`、`shared_buffers=512MB` |
| `redis`、`redis-3629`、`redis-396` | `redis:8.0-alpine` | `maxmemory 512mb` + `noeviction`，默认关闭 RDB / AOF；`redis` 发布到宿主机 `6379` |

版本约束：`prefect-redis` 从 0.2.12 起要求 `prefect>=3.7.4`，所以 3.6.x 线（`3.6.8` 和 `3.6.29` 都一样）
最高只能装 `0.2.11`（已对照 PyPI 元数据确认）。3.9.6 自带 `redis 8.2.0`，本轮配 `prefect-redis 0.3.2`
（0.3.x 要求 `redis>=8.0`）；PyPI 上 2026-12-02 已发布 0.4.0，本轮没有测。
组合乙里每个 Redis 实验组用**自己的** Redis 实例：事件流名 `events` 和 Docket 键前缀 `prefect-server:*` 是固定的，
共用一个实例会互相抢消费。

```
loadgen/ (宿主机) ──同一批事件 / 心跳──▶ server-mem    (A) ──▶ prefect_mem        ┐
                 ├─────────────────────▶ server-redis (B) ──▶ prefect_redis       │
                 ├─────────────────────▶ server-mem-3629 / -396 (C, D)             ├─▶ postgres:16（共用实例，独立库）
                 └─────────────────────▶ server-redis-3629 / -396 (F, E)           ┘
                                                     └──▶ 各自的 redis: DB0 事件总线 · DB1 Docket
telemetry/collector.py ──▶ Docker Engine API (容器 RSS / CPU / 重启 / OOM) + redis-py (水位 / 消费组)
```

## 快速开始

```bash
make venv build up     # 宿主机虚拟环境 + 实验镜像 + 双栈（等两个 Server 通过健康检查）
make versions          # 确认 Version: 3.6.8，并列出 prefect-redis: 0.2.11
make smoke             # 可选：约 4 分钟的端到端冒烟，产出 data/current/report.png
```

前提：Docker（含 Compose v2）与 Python ≥ 3.11。有 `uv` 时用它建虚拟环境，否则回退到 `python3 -m venv`。
压测器和采集器跑在宿主机上，本机**不需要**安装 prefect。

**判断 Server 就绪不要用 `/api/health`**（它不查库）：脚本里一律等 `POST /api/deployments/count` 返回 200 再开压。

## 正式实验流程

一键编排（`scripts/`，各进程的完整输出和本轮参数都落在数据目录里）：

| 目标 | 做什么 | 时长 | 前置 |
| --- | --- | --- | --- |
| `make run-ab` | 组合甲：A / B / C / D 四组同场，3000 个 Deployment × 30 分钟 | 约 38 分钟 | `make down && MEM_LIMIT=512m make up-ab` |
| `make run-redis-ab` | 组合乙：B / F / E，30 分钟调度 + 三段风暴 + Redis 停机 15 秒 + 两次 SIGKILL | 约 62 分钟 | `make build-ab && REDIS_APPENDONLY=yes MEM_LIMIT=512m make up-redis-ab` |
| `make run-redis-storm` | 组合乙的纯风暴对照（空栈，不带调度负载） | 约 16 分钟 | `make down && REDIS_APPENDONLY=yes make up-redis-ab` |
| `make run-ws-storm` | 纯内存 3.6.8 vs 3.9.6：事件 + 反复异常断开的 WebSocket 订阅者 | 约 5 分钟 | `make build`；独立 compose 项目 |
| `make probe-memray` | 阶段 0：在 `server-mem` 进程内用 memray 抓增长调用栈 | 约 15 分钟 | 自动把 `server-mem` 换成 profiler 镜像 |
| `scripts/pg_write_amp.sh` | 1C：单版本 + 独立 PG 的写放大 | 约 25 分钟 / 版本 | 独立 compose 项目，可三个版本同时跑 |
| `pg_migration/seed.sh`、`pg_migration/run_all.sh` | 阶段二：造脏库快照，跑 PG-1～PG-5 | 约 20 + 60 分钟 | 独立 compose 项目，见 [pg_migration/README.md](pg_migration/README.md) |

结果目录用 `DATA=数据目录` 指定（默认 `data/current`），例如 `DATA=data/churn-ab-512m make run-ab`。

也可以沿用三个终端的手动流程：

```bash
make reset-data          # 0. 清空上一轮数据（data/current/）
make collect             # 1. 终端 1：采集 -> metrics.csv（Ctrl+C 停止，或 COLLECT_ARGS="--duration 45m"）
make storm               # 2. 终端 2：场景 1 事件风暴（默认 200 ev/s、20 分钟）
make chaos               # 3. 终端 3：第 10 分钟起强杀实验组，共 3 次、间隔 3 分钟
make report              # 4. 出图 report.png + 文字摘要 report.txt
make archive NAME=run1   # 5. 归档到 data/run1/
```

场景 2（调度压测）建议单独跑一轮：`make reset-data`，终端 1 `make collect`，终端 2 `make churn`
（默认 300 个空壳 Deployment、20 个虚拟 Worker 每 5s 心跳、30 分钟），最后 `make report`。

`make` 或 `make help` 查看全部目标。

**默认参数下对照组不会 OOM。** 要在窗口内复现“对照组 OOM 锯齿、实验组不 OOM”，用调参后的场景 2
（结果见 `data/churn-tuned-320m/`，对照组在第 6.5 和 23.8 分钟各被 OOM Kill 一次）：

```bash
make down && MEM_LIMIT=320m make up && make reset-data
# 终端 1: make collect
# 终端 2: make churn CHURN_ARGS="--deployments 3000 --create-concurrency 24 --duration 24m"
# 终端 3: 等 churn 打印出“心跳一次”（注册完成）之后再 make chaos，这样第 1 次强杀落在心跳阶段第 10 分钟
# 压测结束后让 collect 再采约 2 分钟，Ctrl+C 停止，然后 make report
```

想验证“只迁事件总线、Docket 留在进程内”够不够：用 `MEM_LIMIT=384m DOCKET_URL=memory:// make up` 起栈，
再跑 3000 个 Deployment（结果见 `data/probe-c-docket-memory/`，结论是不够）。

## 场景与参数

| 目标 | 脚本 | 压什么 | 默认 | 覆盖方式 |
| --- | --- | --- | --- | --- |
| `make storm` | `loadgen/event_storm.py` | **Messaging Broker & Cache**：`POST /api/events` 每批 50 条、单条 3.5 KB；每个 Server 5 个协程反复建断 `/api/events/out` | 200 ev/s，20 分钟 | `make storm STORM_ARGS="--rate 300 --duration 15m --payload-kb 4 --ws-clients 10"` |
| `make churn` | `loadgen/deployment_churn.py` | **Scheduler & Docket**：每分钟 Cron 的空壳 Deployment（没有 Worker 执行）+ Worker 心跳 | 300 个，心跳 5s，30 分钟 | `make churn CHURN_ARGS="--deployments 500 --heartbeat-every 2"` |
| `make chaos` | `loadgen/chaos_kill.sh` | **强杀后的自愈**：`SIGKILL` 实验组，验证 Redis 侧是否“转移漏水” | 600s 后开杀，3 次，间隔 180s | `make chaos CHAOS_ARGS="--first-delay 0 --count 1"` |
| （组合乙编排内调用） | `loadgen/redis_restart.sh` | **Redis 短暂不可用**：停容器 N 秒再拉起，记下时间线 | 600s 后停 15s | `./loadgen/redis_restart.sh --first-delay 0 --down 20 redis-3629` |
| `make collect` | `telemetry/collector.py` | 容器 RSS / CPU / 重启 / OOM + 每个 Redis 实例的内存 / 水位 / 消费组 / 键数 | 5s 间隔 | `COLLECT_ARGS="--interval 2 --extra-redis server-redis-396=redis://:pwd@127.0.0.1:6382/0"` |
| `make pg-stats` | `telemetry/pg_stats.py sample` | 共用 PG 的连接数（按状态）/ 事务 / WAL 速率 / 锁等待 | 5s 间隔 | 另有 `snapshot` / `diff` / `compare` 三个子命令 |

栈的开关（对 `make up*` / `make config` 生效）：`MEM_LIMIT=512m`（各 Server 内存上限）、
`REDIS_MAXMEMORY=256mb`、`TRIM_IDLE_THRESHOLD=60`（消费组闲置多久算不活跃，不是保留时长，见修正第 16 条）、
`TRIM_EVERY=15`（流裁剪周期，秒）、`DOCKET_URL=memory://`（“只迁事件队列、漏迁 Docket”的对照轮次）、
`REDIS_APPENDONLY=yes`（Redis 开 AOF，停机演练时数据还在）、`PG_MAX_CONNECTIONS` / `PG_SHARED_BUFFERS`，
以及端口 `MEM_PORT` / `REDIS_STACK_PORT` / `REDIS_PORT`、`MEM3629_PORT` / `MEM396_PORT`、`REDIS3629_*` / `REDIS396_*`。

## 输出文件（`data/current/`）

| 文件 | 来源 | 关键列 |
| --- | --- | --- |
| `metrics.csv` | collector | `server_mem_rss_mb`、`server_redis_rss_mb`、`*_anon_mb`、`*_restart_count`、`*_oom_count`、`redis_used_mem_mb`、`redis_events_xlen`、`redis_ephemeral_groups`、`redis_docket_keys` 等 |
| `event_storm.csv` | event_storm | 每 5s：`{mem,redis}_eps`、`_p50_ms` / `_p95_ms`、`_err`、`_skipped`、`_ws_rxps` 等 |
| `deployment_churn.csv` | deployment_churn | 每 5s：`{mem,redis}_hb_ok` / `_hb_err` / `_hb_p95_ms`、`_runs_scheduled`、`_runs_late` |
| `chaos_kills.csv` | chaos_kill | `ts_kill`、`ts_recovered`、`downtime_s`、`auto_restarted` |
| `pg_stats.csv` | pg_stats | 共用 PG 的 `connections` / `active` / `idle_in_transaction` / `lock_waits` / `xact_per_s` / `wal_mb_per_s` |
| `report.png` / `report.txt` | plot_report | 各组曲线图 + 可量化的文字摘要（峰值、末值、第 5 分钟基线与净增量、后 50% 斜率、每 5 分钟分段斜率、OOM 次数…） |

一键编排的数据目录里还有 `params.txt`（本轮参数）、`logs/`（各进程完整输出）和编排脚本的副本 `run.sh`。

## 实测结论（2026-12-05）

数据都在 `data/` 下：`make archive` 的归档目录、`data/probes*/` 和 `data/probe-c-docket-memory/`，每个目录里有
`report.png` / `report.txt`、CSV、`logs/`（各进程完整输出和当轮的编排脚本）和 `params.txt`（当轮参数）。
`data/probe-c-docket-memory-interrupted/` 是因宿主机挂起而作废的一次尝试（目录里有 `NOTE.txt`）。
环境：Docker 29.5.2 + Compose 5.1.4，WSL2 内核 5.15（cgroup v1），32 核 / 16 GB，容器禁用 swap。

| 轮次 | 数据目录 | 参数 | 对照组 A（内存模式） | 实验组 B（Redis） |
| --- | --- | --- | --- | --- |
| 场景 1 默认 | `storm-default` | 200 ev/s × 3.5 KB × 20 分钟，5 个 WS 闪断，3 次 SIGKILL | 188 → 198 MB（拟合 +0.56 MB/min，台阶式），0 次错误 | 强杀前 201 → 207 MB；3 次停机 12 / 11 / 11 s；Redis 27～92 MB 锯齿 |
| 场景 2 默认 | `churn-default` | 300 个 Deployment，30 分钟 | 180 → 297 MB，分段斜率 +8.8 → +0.3 MB/min | 193 → 273 MB，第 10 分钟后走平 |
| 探针 P1～P3 | `probes` | 接在场景 1 之后：1000 ev/s；25 个 WS 每秒约 65 次建连；20 KB payload | 全程持平（247～249 MB） | 1000 ev/s 时 Redis 写满，见第 4 条 |
| 探针 P4 | `probes/churn5x` | 接在场景 2 之后：1500 个 Deployment × 14 分钟 | +6.6 MB/min（14 分钟 +95 MB） | +0.15 MB/min |
| 场景 2 调参 ① | `churn-tuned-384m` | 3000 个 Deployment，`MEM_LIMIT=384m`，30 分钟，3 次 SIGKILL | 第 26 分钟触顶，**OOM Kill 1 次** | 无 OOM；强杀 15 / 11 / 12 s 恢复 |
| 场景 2 调参 ② | `churn-tuned-320m` | 同上，`MEM_LIMIT=320m`，24 分钟 | **OOM Kill 2 次**（第 6.5、23.8 分钟） | 无 OOM，峰值 276.5 MB；强杀 11 / 11 / 11 s 恢复 |
| C 组探针 | `probe-c-docket-memory` | 实验组改成 `DOCKET_URL=memory://`（Redis 事件 + 进程内 Docket，记为 C），3000 个 Deployment，`MEM_LIMIT=384m`，10 分钟 | 261 → 357 MB（前后两段 +12.0 / +5.8 MB/min） | C：258 → 299 MB（+4.0 / +3.4 MB/min），第 10 分钟仍在涨 |

1. **让对照组涨的是调度，不是事件。** 事件风暴下对照组 20 分钟只涨 10 MB，而且增量逐段收敛；把事件速率 ×5、
   WS 建连提到约 65 次/秒、payload ×6，它都持平。源码上也对得上：3.6.8 的内存 Broker
   （`prefect/server/utilities/messaging/memory.py`）里去重缓存是 `TTLCache(maxsize=1000)`、每个订阅队列
   `maxsize=10000`，事件 WS 的订阅者队列 `maxsize=256` 且在 `finally` 里退订——我读到的这几处都没有无界结构。
   调度负载下则不同：1500～3000 个每分钟 Cron 的 Deployment 让对照组先以 +6～12 MB/min 攀升，约 15 分钟后放缓到
   +0.3～2.5 MB/min（各轮不一）但不回落，三轮里都没有看到明确的平台；增长也不随 Deployment 数线性放大
   （1500 和 3000 差不多）。**对照组进程内具体是哪块结构在涨没有定位**，需要进容器用 memray 抓堆栈。
2. **同条件下实验组走平。** 场景 2 默认轮末值对照组 297 MB、实验组 273 MB（匿名内存 279 vs 239 MB）；P4 末值
   406 vs 289 MB。实验组的 Docket 状态在 Redis DB 1（运行记录约 15 分钟 TTL，稳态几千个键，只占 10～25 MB），
   强杀重启不丢；对照组的对应状态在进程内，OOM 重启就没了。
3. **对照组 OOM / 重启的代价很小，但不止 OOM。** 每次 OOM 到恢复只有 1 个 5 秒间隔的请求全部失败。但贴近上限时
   （≥ 90%）对照组出现过整段 5 秒无响应：调参 ② 里心跳失败 42 次、分布在 4 个间隔，心跳面板上对照组有大量空档。
4. **事件过载（1000 ev/s × 3.5 KB）时两侧的失效方式不同。**
   - 对照组：`POST /api/events` 仍然全部 204，内存稳定在 247 MB，但日志里出现
     `Subscription queue is full, dropping message for topic='events' queue_size=10000`——落后的消费者**静默丢事件**。
     那一步 +45 MB 就是 1 万条积压 payload 的上界（`deepcopy` 不复制 `bytes`，多个订阅共享同一份）。
   - 实验组：消费者掉队 4～11 万条，流跟着最慢的消费者增长（修正第 16 条），约第 150 秒 Redis 到 512 MB，
     `XADD` / `SET` 被拒，`POST /api/events` 返回 500（4 分钟里 1,765 / 2,000 个批次）。**同一实例上的 Docket 心跳、
     调度循环、triggers 评估跟着报错。** 之后只要还有 200 ev/s 的写入，就一直停在满内存的降级状态（实测 8 分钟以上，
     34%～100% 的写入被拒，WS 订阅者收到 0 条事件）；负载完全停止后不到 40 秒自愈，但留下约 4.75 万条已投递未处理的
     消息（`reactive-triggers`）和一批进了死信队列的事件。
   - Redis 容量：每条 3.5 KB 的事件在流里约 4 KB。消费者跟得上时峰值 ≈ 事件速率 × 裁剪周期（60 s）× 4 KB，另加每事件
     2 个键（约 200 B，TTL 300 s 与 1800 s）——200 ev/s 时实测峰值 92 MB，与估算相符。消费者一旦掉队，流只受 Redis
     内存约束：1000 ev/s 下约 150 秒写满 512 MB。两侧的消费者在 200 ev/s 时都跟得上、1000 ev/s 时都掉队。
5. **强杀（本次共 9 次 SIGKILL）**：停机 11～15 s；`docker kill` 都不触发 restart 策略，由脚本 5 s 后手动拉起；
   每次留下 1 个孤儿 `ephemeral-*` 组；开环压测在停机期间打空的批次全部计入失败（场景 1 里 129 个批次、6,450 条，2.7%）；
   重启后在线 WS 订阅者有约 15 秒的回放尖峰；Redis 流照常回落。
6. **A/B 固有差异**：每批 50 条事件的 p95 写入延迟 10.5 ms vs 81.7 ms；调度负载下两侧心跳 p95 相当
   （约 230 ms @ 300 个 Deployment、约 420 ms @ 1500 个）。
7. **进程内 Docket 和内存消息层都在贡献增长，只迁 Docket 不够。** 把实验组的 Docket 改回进程内
   （`DOCKET_URL=memory://`，记为 C；`redis_docket_keys` 保持为 0 可确认生效），在同样 3000 个 Deployment、384 MiB
   上限下跑 10 分钟：B（全 Redis）第 5 分钟起平在 271 MB；C 258 → 299 MB，仍在以约 +3.4 MB/min 上涨；A 261 → 357 MB。
   后 5 分钟 A 的 +5.8 MB/min 里，约 3.4 在只迁了事件总线的 C 上仍然出现（来自进程内 Docket），其余约 2.4 只有全内存的
   A 才有（来自内存消息层）。这是单轮 10 分钟的结果，轮间波动约 5%（两轮 A 在第 10 分钟分别是 340 和 357 MB），
   但两项差异都超出了这个波动。也就是说要让曲线走平，事件总线和 Docket 得一起迁；而事件总线迁到 Redis 正是
   第 4 条里过载风险的来源，Redis 容量要按那一条估算。

## 版本升级对比（2026-12-06）

实验计划见 `docs/upgrade-experiment-plan.md`。各轮数据：`data/churn-ab-512m/`（组合甲）、`data/churn-ab-320m/` 和
`data/churn-ab-320m-cont/`（第二轮）、`data/redis-ab-512m/`（组合乙）、`data/redis-ab-storm/`（纯风暴对照）、`data/redis-ab-storm-diag/` 和
`data/ws-diag-inmemory*/` 和 `data/ws-storm/`（3.9.6 事件订阅问题的聚焦诊断与复现）、`data/pg-write-amp-analysis.txt`（写放大的按行拆解）、
`data/probe-memray/`、`data/probe-memray-netgrowth/`、
`data/probe-mem-breakdown/`、`data/docket-bench/`（阶段 0 的探针和微基准）、`data/pg-write-amp-*/`（写放大）、
`data/pg-migration/`（迁移演练）。

环境同 12-05，另外 PostgreSQL 调到 `max_connections=300`、`shared_buffers=512MB`。这一天的实验大多是四五个以上 Server
同场（宿主机负载 15～20，32 核），心跳延迟的绝对值比 12-05 高，只适合同场横向比较；每一轮的 `metrics.csv` 都没有超过 8 秒的采样间隔。

### 阶段 0：调度负载下 3.6.8 的内存涨在哪

用 `make probe-memray`（`telemetry/memray_launch.py` + `telemetry/memray_report.py`）在 `server-mem` 进程内跟踪分配，
再用隔离的微基准和进程内的内存拆解交叉验证。数据在 `data/probe-memray/`、`data/probe-memray-netgrowth/`、
`data/probe-mem-breakdown/`、`data/docket-bench/`。三种视图各自的跑法（脚本会把 `server-mem` 临时换成带 memray 的镜像，
跑完之后下一次 `make up` 换回来）：

```bash
PROBE_OUT=data/probe-memray make probe-memray                 # 视图 1：每 60 秒一个窗口
PROBE_OUT=data/probe-memray-netgrowth PROBE_SKIP=300 PROBE_WINDOW=9999 make probe-memray   # 视图 2：第 5 分钟才开始跟踪，一直到结束
PROBE_OUT=data/probe-mem-breakdown PROBE_SKIP=99999 PROBE_MEM_SAMPLE=1 make probe-memray   # 视图 3：不跟踪，只记进程内存拆解
docker run --rm -v "$PWD/telemetry/docket_bench.py:/bench.py:ro" --entrypoint python <镜像> /bench.py          # 隔离微基准
```

1. **每 60 秒一个窗口**（`data/probe-memray/`，16 个窗口；每个窗口的 dump 只含“窗口内分配、到窗口结束时仍存活”的内存）：
   稳态阶段每个窗口留存 3～7.6 MB。按内存所在的包：pydocket 33%、SQLAlchemy 28%、标准库 14%、pydantic 8%、cachetools 8%、asyncpg 5%。
   留存最多的调用栈几乎都是同一条：`docket/_redis.py:186～198 patched_eval → fakeredis evalsha`，调用方是
   `monitor_late_runs → Docket.schedule`、Docket worker 的调度循环、`claim` 和锁释放——每执行一次 Lua 脚本，pydocket 0.16
   都要重建回调（`functools.partial`）和 KEYS / ARGV 表再交给 Lua。其余是 SQLAlchemy 的编译产物和几个 1 MB 的临时对象
   （`available_timezones`、`model_dump`、`row_processor`，只在个别窗口出现，不是增长）。
2. **单独跑这一条路径就能复现增长**（`telemetry/docket_bench.py`：在 `memory://` 上反复 `EVALSHA`，不带 Scheduler、数据库和消息层，
   每次 24 万次、三次重复一致）：

   | 镜像 | Docket 后端 | RSS | Python 对象数 |
   | --- | --- | --- | --- |
   | 3.6.8 | pydocket 0.16 + fakeredis（回调每次重建） | **45 → 89～94 MB**，分几级台阶上涨 | 在 5.7 万～15 万之间波动，不累积 |
   | 3.6.29 | pydocket 0.19 + fakeredis（回调只设一次） | 45.3 MB，不变 | 58,451，不变 |
   | 3.9.6 | pydocket 0.27 + burner-redis | 48.8 MB，不变 | 54,184，不变 |

   平均每次调用约 190 字节，和 Server 在调度负载下每分钟涨 1～3 MB 的量级对得上（取决于每分钟执行多少次脚本）。
   这也解释了 12-05 的结论“只迁 Docket 不够、事件总线和 Docket 得一起迁”：内存消息层自己也有贡献（约占三分之一），
   但大头是进程内 Docket。**根因就是 3.6.8 依赖的 pydocket 0.16**；3.6.29 把它升到 0.19，问题消失。
3. **不是“活着的对象在累积”。** 预热后的净增长视图（`data/probe-memray-netgrowth/`，第 5 分钟开始跟踪到第 20 分钟结束）：
   RSS 涨了 176 MB，而这段时间分配、到结束还存活的 Python 对象只有 10.6 MB。进程内拆解（`data/probe-mem-breakdown/`，
   `PROBE_MEM_SAMPLE=1`，每 10 秒把 RSS 拆成几项）在心跳阶段的 11 分钟里：

   | 成分 | 斜率（MB/min） | 说明 |
   | --- | ---: | --- |
   | RSS | +1.97 | 这一轮开着 tracemalloc，Server 比平时慢 |
   | glibc 堆里“已释放但没还给系统”的空闲内存 | **+0.95** | 13.9 → 49.4 MB，一直在涨 |
   | glibc 堆在用（C 扩展的原生分配） | +0.57 | 在 199～206 MB 之间波动 |
   | Python 堆（tracemalloc 当前值） | +0.39 | 在 159～168 MB 之间波动；**峰值从第 26 分钟起一直是 185.2 MB，没再被突破** |

   也就是说 Python 这边的活对象并没有变多，涨的一半是分配器留着没还的空闲内存——大量短命的小对象（每次 `EVALSHA` 的
   回调、Lua 表、参数切片）和长命对象混在一起分配，释放后留下的空洞不能整页还给系统，新分配又用不上。微基准里
   Lua 堆只有 3～27 KB、强制 Lua full GC 前后 RSS 不变，排除了 Lua 自己的垃圾没回收。
4. **两个没有走通 / 容易误判的地方。** memray 的原生跟踪（`native_traces=True`）在完整 Server 上开不到两分半进程就段错误退出
   （exit 139，`data/probe-memray-native-crashed/`），所以原生分配那一半给不出调用栈。另外不让出事件循环的紧循环基准里，
   每次调用取消的 asyncio `Handle` 会堆在 `loop._ready` 里，看起来像“每次调用漏 2 个对象”，那是基准的假象，空闲几秒就回落；
   带 TTL 的键在 fakeredis 上也会被主动过期（2 万个 TTL 5 秒的键，10 秒后 `DBSIZE` 归零）。

### 组合甲：只升级版本，还是引入 Redis

`data/churn-ab-512m/`：`MEM_LIMIT=512m`，四组同场，各 3000 个每分钟 Cron 的空壳 Deployment，注册并发 10（注册耗时 350 秒），心跳 30 分钟，共采样 37.6 分钟。

| 组 | 版本与模式 | RSS 第 5 分钟 | 末值 | 预热后净增 | 后 50% 斜率 | 第 10 分钟起每 5 分钟的分段斜率 | 心跳 p95 中位数 | OOM |
| --- | --- | ---: | ---: | ---: | ---: | --- | ---: | ---: |
| A | 3.6.8 纯内存 | 259 MB | 371 MB | +112 MB | +2.34 MB/min | +4.7、+3.6、+0.5、+2.9、+3.1、+2.2 | 588 ms | 0 |
| B | 3.6.8 + prefect-redis 0.2.11 | 247 MB | 268 MB | +22 MB | +0.33 MB/min | −0.0、+0.1、−0.4、+1.3、+0.2、+0.7 | 565 ms | 0 |
| C | 3.6.29 纯内存 | 242 MB | 266 MB | +24 MB | +0.10 MB/min | +0.8、+0.1、+0.2、+0.2、+0.1、+0.4 | 714 ms | 0 |
| D | 3.9.6 纯内存 | 264 MB | 281 MB | +17 MB | +0.09 MB/min | +0.4、+0.1、+0.1、+0.3、+0.0、−0.7 | 471 ms | 0 |

（RSS、斜率的单位同 `report.txt`：按 1024² 换算，标成 MB。四组心跳失败合计 2 次，重启 0 次。）

1. **版本升级本身就能替代引入 Redis。** C、D 在第 10 分钟后走平，后 50% 斜率 0.10 / 0.09 MB/min，比 B（0.33）还平；
   只有 A 一直在涨。这回答了决策树里的那个分叉：不需要进入“新版本纯内存依然上涨”的分支。
2. **新版本的静态底噪略高。** 第 5 分钟时 D 比 A 高 5 MB、比 B 高 17 MB；空载刚启动时 3.9.6 是 203～213 MB，3.6.8 是 180～182 MB，
   3.6.29 是 196～198 MB。按本机的涨速，多出来的十几 MB 在第 5 分钟就被 A 追平了。
3. **3.9.6 的心跳延迟最低**：p95 中位数 471 ms，其余三组 565～714 ms。
4. **共用 PG 不是瓶颈**：连接数峰值 65（上限 300），全程 0 次锁等待；PG 容器 CPU 均值 116%、峰值 191%，WAL 均值 6.8 MB/s。
   需要留意的是 Server 的连接常驻“idle in transaction”状态（均值 21 个、峰值 50 个），手里攥着核心表的 `ACCESS SHARE` 锁（见修正第 26 条）。
5. **适用范围**：本机的合成调度负载、30 多分钟的窗口。线上是不是同一个增长，要用线上进程做同样的探针才能确认。

### 第二轮：320 MiB 上限

`data/churn-ab-320m/`：三个纯内存版本各起一个独立的小栈（各带一个 PG），`MEM_LIMIT=320m`，3000 个 Deployment，注册并发 10。
注册占了 10.4 分钟（主机当时很忙），心跳 30 分钟，共 42 分钟。

| 组 | RSS 峰值 | 第 5 分钟 | 末值 | 后 50% 斜率 | OOM | 心跳失败 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| A · 3.6.8 | 296 MB | 249 MB | 288 MB | +1.51 MB/min | **1**（第 42.2 分钟） | 1 |
| C · 3.6.29 | 246 MB | 238 MB | 240 MB | −0.09 MB/min | 0 | 1 |
| D · 3.9.6 | 251 MB | 248 MB | 228 MB | −0.33 MB/min | 0 | 0 |

A 从第 25.6 分钟起就在上限的 85% 以上（272 MB），42 分钟时被 OOM Kill；C、D 全程停在 228～251 MB，离上限还有 70 MB 以上。

接着让同一批 Server 又跑了 30 分钟（`data/churn-ab-320m-cont/`，累计约 72 分钟）：C 的匿名内存 224 → 231 MB、D 222 → 216 MB，
每 5 分钟的分段斜率都在 −1.4～+0.9 MB/min 之间，心跳失败 0 / 0，0 次 OOM。A 在上一段结束时被 OOM Kill，单栈 compose 当时没配
restart 策略，这一段全程不在（那个目录里 A 的内存列是容器退出后 cgroup 残留的读数，不是真实值）。
这一轮没有复现 12-05 那种“贴着上限时整段 5 秒无响应”（三组心跳失败都只有 0～1 次），差别在于这次 A 涨得慢
（主机负载高，每分钟的调度次数少了），是从容地涨到上限的，而不是在抖动中撞上去的。

### 组合乙：新版本 + 新版 prefect-redis

`data/redis-ab-512m/`（`make run-redis-ab`）：B（3.6.8 + 0.2.11）、F（3.6.29 + 0.2.11）、E（3.9.6 + 0.3.2）同场，
各带一个 Redis（`maxmemory 512mb`、AOF 开），`MEM_LIMIT=512m`。30 分钟调度压测之后依次是：200 ev/s × 6 分钟
（第 3 分钟把三个 Redis 同时停 15 秒）、1000 ev/s × 5 分钟、停压观察 3 分钟、200 ev/s × 4 分钟（第 1 分钟强杀 B、第 3 分钟强杀 E）。共 60 分钟。

1. **调度阶段三组都走平**（第 5～40 分钟的分段斜率都在 −2.4～+1.1 MB/min 之间，0 次 OOM）。F、E 的 Server RSS 228～234 MB，
   比 B（247～261 MB）低十几 MB，和组合甲里新版本纯内存的水平一样——也就是说上了新版本之后，Docket 和事件总线放在 Redis 还是放在进程内，内存上已经没有差别。
2. **Redis 停机 15 秒（实际不可用 28～29 秒）**：AOF 保住了数据（恢复后 DB 0 有 5.0～6.4 万个键）。B 的 Server 在断连窗口里记了
   13 条 ERROR（Docket worker 心跳、调度循环的 `ConnectionError`，整轮共 68 次）；F、E 在同一个窗口里 0 条。三组在 1 个采样间隔内恢复。
3. **调度负载叠加事件风暴时，Redis 会被写满，而且不会自愈——三组都一样，和 prefect-redis 版本无关。**
   200 ev/s 风暴开始后事件消费者就落后了，流从几百条涨到 3 万多条；1000 ev/s 一上，三个 Redis 都在约 1.5 分钟内顶到 512 MB，
   之后批次几乎全被拒（每 5 秒约 100 个批次返回 500），Server 日志里 `OutOfMemoryError` 7,898 / 6,423 / 6,324 次。
   停压之后调度负载还在，到运行结束（又过了 12 分钟）`XLEN` 仍有 11.3～12.9 万条、Redis 仍占 464～503 MB，没有回落。
   12-05 的场景 1 里“停压后不到 40 秒自愈”只在**没有调度负载**时成立。
4. **饱和状态下的 p95 延迟不能用来比较 prefect-redis 版本**：这一轮三组的事件写入 p95 都是秒级（1.3～2.4 秒），
   反映的是 Server 单进程被调度、心跳、事件、WebSocket 订阅一起占满。同口径的延迟对比见下面的纯风暴对照。
5. **SIGKILL**：B、E 各被强杀一次，19 / 20 秒后恢复；B 留下 1 个孤儿 `ephemeral-*` 消费组（1 → 2），E 没有（3.9.6 + 0.3.2 不再建这个名字的组）。
   E 重启后订阅者回放积压时，对已经断开的 WebSocket 反复 `send()` 失败，约 1 分钟里刷了 21 万行 `asyncio - socket.send() raised exception.` 警告。

**纯风暴对照**（`make run-redis-storm`，空栈、不注册 Deployment，和 12-05 场景 1 同口径）：

`data/redis-ab-storm/`：新起的空栈（库里没有 Deployment），三组同场，和 12-05 场景 1 同口径。

| 200 ev/s × 5 分钟 | B · 3.6.8 + 0.2.11 | F · 3.6.29 + 0.2.11 | E · 3.9.6 + 0.3.2 |
| --- | ---: | ---: | ---: |
| 接收 / 失败批次 | 60,000 / 0 | 60,000 / 0 | 60,000 / 0 |
| POST p50（中位数） | 125 ms | 135 ms | **197 ms → 2,421 ms，一路在涨** |
| POST p95（中位数 / 最大） | 148 / 211 ms | 158 / 223 ms | **2,370 / 3,530 ms** |
| WebSocket 订阅者共收到 | 254,790 条 | 254,360 条 | 40,432 条，每秒收包从 911 掉到 90 |
| 风暴期间 events 流 | 每 60 秒裁剪一次的锯齿，0.9 万～3.2 万条 | 同 B | **不裁剪**，一路涨到 5.7 万条 |
| 停压 90 秒后 Redis 占用 | 121 → 31 MB | 130 → 54 MB | 235 MB，没动 |

| 1000 ev/s × 3 分钟 | B | F | E |
| --- | ---: | ---: | ---: |
| 接收的事件 / 失败 / 跳过的批次 | 132,050 / 959 / 0 | 131,700 / 966 / 0 | **57,400** / 0 / 2,259 |
| Redis 峰值 | 512 MB（约第 9 分钟写满） | 512 MB | 458 MB |
| 主要失败方式 | HTTP 500 × 947（Redis 满了拒写） | HTTP 500 × 874 | 没有报错：Server 太慢，压测器的待发队列（上限 200 批）满了，按开环设计丢弃 |
| 停压后 4 分钟 | `XLEN` 12.2 万 → 9.5 万，512 → 358 MB | 12.2 万 → 9.8 万，412 MB | `XLEN` 11.2 万基本不动，449～455 MB |

1. **0.2.11 “每批 50 条要约 60 次 Redis 往返、p95 约 80 ms”的问题，换到 3.6.29 原样保留（158 ms），换到 0.3.2 也没有解决。**
   不带 WebSocket 订阅者时 E 和 B 一样快（p95 143 ms 对 164 ms）；一旦有订阅者，E 的写入延迟就随时间线性增长。
2. **E 不是把 Redis 写满，而是收不下。** B、F 在 1000 ev/s 下的行为和 12-05 一致（约 1.5 分钟写满 512 MB，然后拒写）；
   E 只接收了 44% 的事件就到不了 maxmemory。
3. **E 的 Server 会被一条死连接拖住。** 风暴 B 开始 100 秒后，E 的日志里出现 `asyncio - socket.send() raised exception.`，
   每分钟约 15 万行，一直持续到运行结束之后（至少 6 分钟、共 89.5 万行），CPU 全程 100%，事件消费者几乎停止消费
   （三个消费组最后只读了 1.1～1.3 万条，积压 11 万条）。这条警告来自 asyncio 的 `_SelectorSocketTransport.write()`：
   连接已经断了，还有代码在不停地往里写。两小时后再看，E 的积压已经排空（`XLEN` = 1），但自愈用了多久没有采到。
   原因见下面的聚焦诊断：是 3.9.6 Server 的问题，不是 prefect-redis 0.3.2 的。
4. **停压后的自愈比 12-05 慢得多。** 12-05 的“不到 40 秒回到个位数”这一轮没有重现：B、F 停压 4 分钟后仍有 9.5 万～9.8 万条，
   排空速度约每秒 130 条；E 完全不动。

**聚焦诊断**（`data/redis-ab-storm-diag/`，只打 B 和 E）：

`data/redis-ab-storm-diag/`：B 和 E 的 Server 都重启过、Redis 清空后从同一个起点出发，只打这两个 Server。

| 阶段 | B · 3.6.8 + 0.2.11 | E · 3.9.6 + 0.3.2 |
| --- | --- | --- |
| 200 ev/s × 3 分钟，**没有** WebSocket 订阅者 | p95 108 ms；结束时流里 1.0 万条，停压 90 秒后排空（52 → 12 MB） | p95 96 ms；和 B 一样（1.0 万条，排空，52 → 12 MB） |
| 200 ev/s × 3 分钟，5 个订阅者 | p95 164 ms，订阅者共收到 14.98 万条；停压 90 秒后流里 3 千条（89 → 28 MB） | p50 从 121 ms 涨到 3,264 ms，p95 3,149 ms；订阅者共收到 3.6 万条（每秒收包 902 → 0）；停压 90 秒后流里还有 3.29 万条（144 → 142 MB） |
| 1000 ev/s × 2 分钟，5 个订阅者 | 结束时流里 11.4 万条，Redis 481 MB | 结束时流里 6.2 万条，Redis 258 MB；订阅者一条事件都没收到 |
| 停压后的自愈 | **约 11 分钟**排空（11.4 万 → 1 条），Redis 481 → 25 MB | **18 分钟后还剩 5.7 万条**（只排了 7%），Redis 235 MB，每 15 秒仍有 1.9 万～4.4 万行往死连接写的警告 |

所以这个问题分两层，两层都和 3.6.x 不同：

5. **带 WebSocket 订阅者时，3.9.6 的事件入站会越来越慢。** 没有订阅者时 E 和 B 一样快；一来订阅者，E 的 POST 延迟就随时间线性增长。
   这不是 prefect-redis 0.3.2 的问题，**纯内存的 3.9.6 也一样，而且更严重**（`data/ws-diag-inmemory/`，空栈、200 ev/s、5 个订阅者、
   一半的连接不发 close 帧直接断开）：3.6.8 纯内存 p95 20～50 ms、订阅者每秒收到约 800 条、3.6 万条事件全部接收；
   3.9.6 纯内存 35 秒内 p50 就到了 5～7 秒，订阅者每秒只收到 60～120 条，3.6 万条事件只接收了 2.35 万条（压测器队列满了）。
   3.9.6 的 Server 日志里 `asyncio - socket.send() raised exception.` 约 2,000 行/秒（4 分半 35 万行）——连接已经断了，
   还有代码在不停地往里写；事件循环被它占满，连 Scheduler 的后台任务都开始报 asyncpg 连接超时（9 秒）。
6. **触发条件是订阅者异常断开。** `data/ws-diag-inmemory-triggers/`：订阅者都正常关闭（发 close 帧）再重连，或者保持长连接不断，
   3.9.6 的 p95 都是约 72 ms、0 行警告。也就是说网络闪断、客户端进程被杀、笔记本合盖这类“没打招呼就断”的情况才会留下坏订阅，
   每断一次多一个，每个都在处理全量事件流。3.6.8 在同样的压测下只记 `Exception in ASGI application`（`websocket.send` after
   `websocket.close`），不会留下坏订阅，`socket.send()` 警告是 0 行。
   - 3.6.29 的验证范围要窄：纯内存 3.6.29 只在 1C 那轮（50 ev/s + 2 个订阅者）里跑过，日志里这种警告是 0 行、订阅者收包稳定；
     带 Redis 的 F 组在 200 ev/s + 5 个订阅者下也是 0 行。**纯内存 3.6.29 没有在 200 ev/s + 5 个订阅者下单独测过。**
   - 旁证：同一个问题在轻负载下也看得到，只是没拖垮——1C 那轮里纯内存 3.9.6 的日志有 36,504 行 `socket.send()` 警告，
     3.6.8 和 3.6.29 都是 0 行。
   - 复现：`make run-ws-storm`（约 5 分钟，纯内存 3.6.8 和 3.9.6 各起一个空栈）。用这条命令复跑的结果（`data/ws-storm/`）：
     3.6.8 接收 36,000 条、p95 11 ms、订阅者收到 15.0 万条、0 行警告；3.9.6 只接收 29,650 条、p50 4.8 秒、
     订阅者收到 4.6 万条、65.6 万行警告。`WS_ABRUPT_RATIO=0 make run-ws-storm` 是“都正常关闭”的对照。
7. **对升级的含义**：3.9.6 的内存曲线很好，但只要有事件订阅者（开着不关的 UI、用 `PrefectEventSubscriber` 的程序），
   一次事件高峰叠加几次异常断连就可能把 Server 拖垮。升到 3.9.6 之前要在预发环境里专门验证这一条，或者先停在 3.6.29。
   没有搜到对应的已知 issue（3.9.6 发布才一周）。组合乙编排里的风暴阶段用的是同样的闪断压测，所以 E 在那一轮里的
   p95 延迟和“不自愈”都是这个问题造成的，不能当成 prefect-redis 0.3.2 的缺陷。

### PostgreSQL 写放大

`scripts/pg_write_amp.sh`：三个版本各用自己的 PostgreSQL 实例（`docker/compose.single.yml`，预加载 `pg_stat_statements`），
同一份 15 分钟标准负载（3000 个 Deployment 的调度压测 + 50 ev/s × 1 KB 的事件风暴），前后各采一份统计快照做差。
数据在 `data/pg-write-amp-{368,3629,396}/`，对比表 `data/pg-write-amp-compare.txt`
（`telemetry/pg_stats.py compare`）。第一轮的测量窗口被重注册污染了，原样留在 `data/pg-write-amp-run1-*/`，不要引用。

| 15 分钟内的增量 | 3.6.8 | 3.6.29 | 3.9.6 |
| --- | ---: | ---: | ---: |
| WAL 生成量（LSN 差） | 1,681 MB | 1,617 MB | 1,855 MB |
| 事务提交 | 16,340 | 17,036 | 20,285 |
| 死锁 / 锁等待 | 0 / 0 | 0 / 0 | 0 / 0 |
| 元组插入 | 518,942 | 503,467 | 552,987 |
| 元组更新 | 168,431 | 158,183 | 175,768 |
| 库体积增量 | 380 MB | 408 MB | 452 MB |
| `flow_run` 插入 / 更新 | 157,811 / 164,586 | 147,039 / 154,430 | 162,687 / 171,904 |
| `events` 插入 | 51,792 | 52,394 | 54,213 |
| `event_resources` 插入 | 144,301 | 149,117 | 163,669 |
| `flow_run` / `event_resources` 的索引数 | 23 / 3 | 24 / 3 | 26 / 5 |
| 每插入一行 `flow_run` 对应的 WAL | 10.9 KB | 11.3 KB | 11.7 KB |
| Server 匿名内存末值 / 后 50% 斜率 | 280 MB / +1.85 MB/min | 233 MB / +0.17 MB/min | 237 MB / −0.01 MB/min |

1. **写放大不会因为升级而变好，反而略有变差。** 3.9.6 的 WAL 比 3.6.8 多 10%，事务提交多 24%，库体积增量多 19%；
   3.6.29 和 3.6.8 大体相当（每行插入的 WAL 高 14%，但行数少一些，两个方向抵消）。
2. **多出来的 WAL 在调度路径上。** 语句级（WAL 最多的几条，3.6.8 / 3.6.29 / 3.9.6）：`INSERT INTO flow_run` 528 / 560 / 605 MB，
   批量 `UPDATE flow_run SET state_id = flow_run_state.id …` 332 / 283 / 460 MB，`INSERT INTO flow_run_state` 175 / 166 / 185 MB，
   `INSERT INTO events` 146 / 143 / 150 MB，`INSERT INTO event_resources` 52 / 63 / 116 MB。
   原因有两层：索引更多（`flow_run` 26 个对 23 个，每行插入的 WAL 记录 28.4 条对 25.4 条），以及 3.9.6 的调度路径本身写得更多
   （批量 UPDATE 触及的行多 36%；`event_resources` 改成单行插入，每行 WAL 高 33%）。
3. **死锁和锁等待在三个版本上都是 0**（锁等待是每 5 秒一次的瞬时采样，很短的等待会漏掉）。心跳失败 0，事件 50 ev/s 全部接收。
4. 同一轮里的 Server 内存和组合甲一致：3.6.8 每分钟涨 1.85 MB，另外两个版本走平。
5. 可信度：每个版本只跑了一轮，5% 以内的版本间差别在噪声内；窗口是重注册之后的补排期，不是稳态；Top 语句的 WAL 只覆盖总量的
   76%～85%，语句级的拆解只解释方向。表里 `INSERT INTO event_resources` 那一行对 3.6.x 是下界：快照只保留 WAL 最多的 60 条语句，
   3.6.x 的名额被批量 UPDATE 的变体挤掉了，按行数折算应是约 78 / 83 MB。
6. 按行归一的拆解（每条语句每行 WAL 多少 KB、WAL 记录多少条）在 `data/pg-write-amp-analysis.txt`，子代理的原始分析。
   要点：`flow_run` 每行插入的 WAL 记录从 25.4 条涨到 28.4 条，对应索引从 23 个涨到 26 个；3.9.6 的批量 UPDATE 多触及 36% 的行。
   第一轮（窗口不可比，见上）里 3.6.29 的 `events` 表插入数比确认接收的还少，第二轮没有复现，没有定位。

### 迁移与回滚演练

在独立的 compose 项目里，从一份带真实体量数据的 3.6.8 脏库快照（`pg_migration/snapshots/baseline_368.dump`）克隆出库，
依次跑 PG-1～PG-5。脚本、逐步操作和完整数字见 [pg_migration/README.md](pg_migration/README.md)。

脏库快照 4.8 GB：110 万条 `events`、360 万条 `event_resources`、25 万条 `flow_run`、24 万条 `task_run` / `log`，
外加两个存量 Deployment 和真实 Worker 跑出来的 Task 与日志。

1. **普通账号能升级，但必须是所有表的 owner。** 只给 DML 权限会在第一条迁移上报 `must be owner of table flow_run`。
   库里缺 `pg_trgm` 不会挡住升级（这 11 条迁移不需要新建扩展），但 7 个 trigram 索引会悄悄缺失，升级前后要查。
2. **带数据的迁移很快，而且不挡读写。** 4.8 GB 的库 → 3.6.29 用 9.5 秒（2 条迁移），→ 3.9.6 用 16.5 秒（11 条迁移），
   最长的一条语句 3.5 秒（在 360 万行的 `event_resources` 上并发建索引）。新索引全部是 `CREATE INDEX CONCURRENTLY`，
   升级期间没有任何会话等锁。
3. **不要让多个副本各自自动迁移。** 两个 3.9.6 副本同时启动时在同一条建索引语句上 `deadlock detected`，
   输的一方重启后迁移“成功”，但留下一个 INVALID 索引 `ix_flow_run__schedule_id_scheduler`，不会自愈。
   先单进程升级（16 秒），再带 `PREFECT_SERVER_DATABASE_MIGRATE_ON_START=false` 起两个副本：0 报错。
4. **迁移前要停旧 Server 并踢掉连接。** 旧 Server 的 idle in transaction 连接会让并发建索引一直等（实测等了 62 秒）；
   最后一条 `ALTER TABLE log ADD COLUMN` 一旦排在这种事务后面，`log` 表的查询和写入会全部被堵住（实测 71 秒）。
   迁移超时要设得比最长语句大好几倍，设小了会把并发建索引掐断并留下 INVALID 索引，其中最早的两个索引没有后续迁移帮忙重建。
   两个版本管超时的变量还不一样：3.6.29 的迁移受普通语句超时 `PREFECT_SERVER_DATABASE_TIMEOUT`（默认 10 秒）约束，
   3.9.6 才有独立的 `PREFECT_SERVER_DATABASE_MIGRATION_TIMEOUT`。
5. **回滚有三条路。** 直接把镜像降回 3.6.8：起不来（`Can't locate revision identified by 'eabe8d83132d'`，容器 exit 3）；
   关掉自动迁移能起来并冒烟通过，但只是应急。`prefect server database downgrade -y -r 9e83011d1f2a`：成功，4.6 秒。
   从备份恢复：停服务 1.7 秒 + 踢连接 0.2 秒 + 删库重建 1.1 秒 + `pg_restore -j 4` 38.5 秒 + 拉起 3.6.8 6.7 秒，
   **端到端 RTO 48 秒**（代价是丢掉升级后写入的数据）。
6. **滚动升级的顺序只能是“先 Server，后 Client / Worker”。** 3.6.8 的 SDK + Worker 连 3.9.6 的 Server，六项检查全过
   （注册、执行存量 Deployment、执行新 Deployment、本地运行、发事件、WebSocket 订阅）。反过来 3.9.6 的 Worker 连 3.6.8 的 Server：
   REST 还通（注册、本地运行都过），但事件流的 WebSocket 认证过不去——3.6.8 把 3.9.6 客户端发的 `{"type": "auth", "token": null}`
   当成事件去校验，报 `ValidationError` 后直接断开，客户端报 `Unable to authenticate to the event stream`，
   Flow Run 被标成 CRASHED，事件也发不进去。没有出现 422；订阅通道 `/api/events/out` 本身是兼容的。

## 怎么看结果（按实测修正后的判据）

| 观察指标 | 对照组 A | 实验组 B | 异常时先看什么 |
| --- | --- | --- | --- |
| Server RSS 曲线 | 事件风暴下基本持平；调度负载下先快后慢地攀升，到上限后 OOMKill 并自动拉起（锯齿） | 走平，无 OOM | 实验组也持续攀升 → 对照 `redis_docket_keys` 确认 Docket 确实在 Redis，再进容器用 `memray` 抓堆栈 |
| `restart_count` 与 `oom_count` | 两者同步 +1 = 真实 OOMKill | 强杀时都不变（`auto_restarted=0`） | 只看 `restart_count` 会漏掉强杀，只看 `chaos_kills.csv` 会漏掉 OOM |
| Redis `used_memory` | 无 | 场景 1 默认 27～92 MB 锯齿；场景 2 ≤ 25 MB | 贴近 `maxmemory` 就是第 4 条的过载状态；裁剪后的基线在 30 分钟内缓慢抬高是 `triggers:seen` 键的 30 分钟 TTL，不是泄漏 |
| `XLEN events` 与消费组 | 无 | 跟得上时是约 60 s 周期的锯齿；停压后回到个位数 | XLEN 持续抬高 = 有消费者掉队，对照 `redis_events_pending` 和日志里的 `OutOfMemoryError` |
| Redis DB 1（Docket） | 无 | 调度负载下涨到几千后稳定，强杀重启不丢 | 始终只有启动时的约 43 个 → `PREFECT_SERVER_DOCKET_URL` 未生效，Docket 仍在进程内 |
| `POST /api/events` 结果 | 全 204，但要看日志有没有 `queue is full` | 500 = Redis 满或不可用 | 两侧的“成功”含义不同：对照组可能已经在丢 |

量化口径（`report.txt` 里都有）：`容器 RSS 后 50% 斜率`（MB/min）、`OOM 次数`（Docker `oom` 事件，累计值）、
`重启次数`（restart 策略触发）、`events 流 XLEN 峰值 / 末值`、`ephemeral-* 消费组 峰值 / 末值`。
调度负载下 RSS 会被约 60 s 一次的调度抖动干扰，判断趋势时把“后 50% 斜率”和分段斜率（每 3～5 分钟一段）一起看。

## 相对原设计文档的修正

以下均为对照 3.6.8 / 0.2.11 源码或在本机实测后的结论，脚本与配置已按此实现。

1. **`docker kill` 不会触发 restart 策略**（Docker 29 实测：容器停在 `exited/137`，`RestartCount` 不变）。
   只有真实 OOMKill 才会被自动拉起并使 `RestartCount +1`。`chaos_kill.sh` 在 5s 内没等到自动拉起就
   手动 `docker start`（模拟 K8s 重新拉起 Pod），并在 CSV 里记 `auto_restarted=0`。因此采集器同时记录
   `restart_count`（≈ OOM / 崩溃重启）和基于 Docker `oom` 事件的 `oom_count`。
2. **`ephemeral-*` 消费组是每个 Server 进程一个，不是每个 WebSocket 连接一个。** 所以 WS 闪断不会增删
   Redis 消费组；而每次 SIGKILL 会留下一个孤儿组（实测：强杀 3 次后 1 → 4 且不回落，原因见第 16 条）。验收表里
   “僵尸 ephemeral-* 组归零”在 0.2.11 上不成立——真正要盯的是它**是否阻塞裁剪**，即 `XLEN` 能否回落
   （冒烟中强杀重启后 `XLEN` 照常回落，停压后降到 1，没有被孤儿组卡住）。
   另外 0.2.11 每 60s（`TRIM_EVERY`）才裁剪一次，所以 `XLEN` 正常就是“约 60s 周期的锯齿，峰值 ≈ 事件速率 × 60s”
   （冒烟 50 ev/s 时峰值约 4000；200 ev/s 时约 1.2 万）。只进不出、停压后不回落才算异常。
3. **强杀重启后，实验组在线的 WS 订阅者会把流里保留的积压再收一遍**（冒烟中 WS 接收速率从约 230 ev/s 突增到
   约 900 ev/s，合计比按注入量估算的多约 3,700 条；对照组没有这个现象）。推断原因：新进程的 ephemeral 消费组以
   `id=0` 建组，从流头重读尚未裁剪的积压，再分发给当时在线的订阅者——依据是 0.2.11 的 `ephemeral_subscription`
   实现，且与数据吻合，未做进一步验证。正式实验时留意 `WebSocket subscribers` 面板。
4. **`/api/events/out` 的两条硬性要求**：(a) 必须带子协议 `prefect`，先发 `{"type": "auth"}`，收到 `auth_success`
   后再发 `{"type": "filter", "filter": {...}, "backfill": false}`；(b) filter 里**必须显式给 `occurred` 窗口**。
   3.6.8 的 `EventOccurredFilter.until` 默认值是“校验过滤器的时刻”，不传的话订阅之后发生的实时事件会被全部
   过滤掉——实测长连接订阅者注入 1000 条只收到 0 条。压测器按官方客户端 `PrefectEventSubscriber` 的做法自动补上
   （`since = 现在 − 1 分钟`、`until = 现在 + 365 天`）。另外，镜像内置的 OSS UI 产物里没有找到对这条 WebSocket
   的引用，所以“订阅者闪断”模拟的是官方事件订阅客户端这类消费者，而不是浏览器页面。
5. **Prefect 3.6.8 的 Docket 实际是 `pydocket`**（`docket` 的后继包），设置项仍是 `PREFECT_SERVER_DOCKET_URL`
   （默认 `memory://`）。镜像自带的依赖已含 Redis 支持，Docket 落在 DB 1 已实测。
6. **压测器直连容器，不读 `http_proxy` 等环境变量。** 很多开发机的 `no_proxy` 写成 `127.*`，Python 不认这种
   通配，结果发往 `127.0.0.1` 的请求会悄悄经过本地代理——容器重启时代理替上游回 502，错误类型和延迟都不真实
   （冒烟时踩到）。脚本里用 `trust_env=False` / `proxy=None` 规避。
7. **事件写入延迟两侧天然不同**：每批 50 条事件，对照组稳态 p95 约 11 ms，实验组约 75 ms。原因是 0.2.11 的
   Publisher 每 5 条 flush 一次且逐条 `XADD`（一批约 60 次 Redis 往返）。这是预期差异，不是故障；对照内存曲线时
   不要把它当成异常。
8. **事件 id 每次运行都唯一**（与 `--seed` 无关）。实验组的去重缓存按 id 记 5 分钟，若复用种子导致 id 重复，
   重复事件会被 Redis 侧静默吞掉，破坏 A/B 对称。
9. **compose 相对文档的增补**：`memswap_limit` 与 `mem_limit` 相等（禁用 swap，OOM 行为可复现）、两个 Server 的
   healthcheck（`make up` 用 `--wait` 等到就绪）、显式 `container_name`、关闭用量统计上报、日志轮转、
   `DOCKET_URL` 开关。
10. **Scheduler 的排期窗口是 1 小时**（主循环 60s、近期变更循环 5s），所以每个“每分钟 Cron”的空壳 Deployment
    会稳定维持约 60 条 Scheduled Run，之后陆续转 Late。300 个即约 1.8 万条，属正常现象；可用
    `CHURN_ARGS="--max-scheduled-runs 3"` 压低。
11. **创建类 REST 路径要带尾斜杠**（`/api/flows/`、`/api/work_pools/`、`/api/deployments/`），否则得到 307。
    另外这些接口是按 `(flow_id, name)` upsert 的，所以 `deployment_churn.py` 可以重复运行。
12. **`docker compose down` 默认不删匿名卷。** PostgreSQL（`/var/lib/postgresql/data`）和 Redis（`/data`）
    用的都是镜像声明的匿名卷，不带 `-v` 的 down 只删容器，每次 down/up 会在磁盘上留下一对孤儿卷
    （一轮场景 1 之后的 PostgreSQL 卷约 1.2 GB）。`make down` 现在带 `-v`；查看遗留用
    `docker volume ls -f dangling=true`。
13. **`chaos_kill.sh` 里的 `curl` 也要绕开代理**（同第 6 条）。`no_proxy=127.*` 这种写法 curl 不认，健康探测会
    悄悄走 `http_proxy`，停机时长就量不准。已加 `--noproxy '*'`。
14. **Late 的 Flow Run 不能按 `state.type=LATE` 统计。** Late 是 `state.name`，它的 `state.type` 仍然是
    `SCHEDULED`，按 `type=LATE` 过滤会得到 422。`deployment_churn.py` 现在用“`SCHEDULED` 且
    `expected_start_time` 早于现在”来统计。
15. **实验组每个事件在 Redis DB 0 里留两个键，TTL 不同**（实测）：`message:messaging-cache:<id>`（TTL 300 s，
    约 104 B，发布去重缓存）和 `triggers:seen:<id>`（TTL 1800 s，约 96 B，triggers 消费者的去重）。所以
    `redis_db0_keys` 的稳态 ≈ 事件速率 × 2100，**30 分钟内看必然单调上涨，这不是泄漏**；要 30 分钟后才走平。
    事件本体在流里每条另占约 4 KB（3.5 KB payload 时）。
16. **0.2.11 的流裁剪没有时间维度，保留量由最慢的活跃消费组决定。** `prefect_redis/messaging.py` 每
    `TRIM_EVERY` 秒执行一次 `XTRIM events MINID <所有活跃消费组中最低的 last-delivered-id>`。
    `TRIM_IDLE_THRESHOLD` 只是“消费组的消费者全部空闲多久就视为不活跃、不参与计算”的门槛，**不是保留时长**。
    消费者跟得上时流自然呈 `TRIM_EVERY` 周期的锯齿；消费者掉队时流以输入速率增长。强杀留下的孤儿
    `ephemeral-*` 组里有一个永远空闲的死消费者，既不参与裁剪计算，也不会被“空消费组清理”删掉，每次强杀累积一个。
17. **Docket 的运行记录带约 15 分钟 TTL。** 实验组在 DB 1 里是 `prefect-server:runs:<uuid>` 哈希（含 cloudpickle
    过的 args / kwargs），稳态键数 ≈ Docket 运行速率 × 900 s（300 个每分钟 Cron 的 Deployment ≈ 4,500 个）。
    对照组的对应结构在进程内（fakeredis）；它在场景 2 的增长里占多大比例，见实测结论第 7 条。
18. **Docker 守护进程的事件缓冲只留得住约 2 分钟。** 4 个带健康检查的容器每 5 秒产生 exec 事件，很快把 `oom`
    事件冲掉；`collector.py` 原先每拍重新查询，`oom_count` 会在 1 分钟后回落到 0。现在按事件去重后累加。

以下为 2026-12-06 做升级实验时的修正。

19. **带 profile 的服务不会被执行时不带 profile 的 `docker compose down` 删掉。** 原来的 `make down` 只清掉默认的两组；
    C / D / F / E 的容器还活着，下一次 `make up-ab` 看到配置没变就不重建，它们继续连着已经删掉的 PostgreSQL——
    表现为对新库什么表都没建、接口全部 503。`make down` 现在带 `--profile "*"`。
20. **判断 Server 就绪不要用 `/api/health`，它不查库。** 编排脚本一律等 `POST /api/deployments/count` 返回 200 再开压
    （`scripts/run_churn.sh`、`pg_migration/lib.sh` 的 `wait_ready`）。`docker compose run` 默认也不发布服务端口，
    宿主机上的压测器要访问一次性容器得加 `--service-ports`。
21. **带着 memray 跟踪的 Server 收到 SIGTERM 后无法优雅停机**（120 秒退不出来，`docker stop` 超时后 SIGKILL，进行中的窗口就丢了）；
    而每个窗口边界上关 Tracker 只需要不到一秒。`memray_launch.py` 现在把 uvicorn 的 `handle_exit` 包了一层：
    先停跟踪、落盘，再走正常停机；落盘 60 秒后还没退出就直接退出。
22. **“窗口内分配、窗口末仍存活”和“预热后净增长”是两个不同的视图。** 前者按短窗口看每分钟留下了什么，
    分不清会活过窗口边界的短命垃圾和真正的累积；后者从预热后开始跟踪一直到进程结束，才是净增长。
    memray 的 `Tracker` 可以在非主线程里启停，`native_traces=True` 也可以。
23. **紧循环的微基准会让事件循环挨饿。** 不让出事件循环时，每次 `EVALSHA` 取消的 `Handle`（连同它拷贝的 `Context`）
    都堆在 `loop._ready` 里，看起来像“每次调用漏 2 个对象”；每次调用后 `sleep(0)` 就不涨（见 `telemetry/docket_bench.py`）。
24. **`deployment_churn.py` 每次启动都会把 N 个 Deployment 重新 upsert 一遍**（同名即更新，服务端会删掉未来的 Run 再重排），
    这是很重的一批写。量 PG 写入量时，快照 A 必须在注册完成之后才采，否则区间里混进了重注册
    （`scripts/pg_write_amp.sh` 等 churn 日志出现“注册耗时”后才采）。
25. **调度负载和事件风暴叠加时，200 ev/s 也能把 Redis 写满，而且停压后不自愈。** 12-05 的“1000 ev/s 写满、停压后 40 秒自愈”
    是在空栈上测的；调度负载每分钟产生新事件，消费者腾不出手去消化十几万条积压，流就一直贴着 maxmemory。容量要按
    “调度自身的事件速率 + 突发”一起估，不能只看 `POST /api/events` 的速率。
26. **Server 的连接会常驻“idle in transaction”，手里拿着核心表的 `ACCESS SHARE` 锁。** 4 个 Server 同场时这种连接
    均值 21 个、峰值 50 个，实测见过持续 33 秒的事务持有 `flow_run` 及其全部索引的 `ACCESS SHARE`。
    需要独占锁的 DDL 会被它挡住，所以迁移前要先停旧 Server 并踢掉连接（见 PG-2）。
27. **3.9.6 重启后回放积压时会对已断开的 WebSocket 反复 `send()` 失败。** 一次就刷了 21 万行 `socket.send() raised exception.`，
    线上要留意日志量。
28. **`pg_stat_user_tables.idx_scan` 对没有索引的表是 NULL**，做差时要按 0 处理；`pg_stat_statements` 里同一条语句的
    不同绑定参数变体（`ANY($1::UUID[])` 和 `ANY($12::UUID[])`）是不同的 `queryid`，按语句汇总时要先抹掉序号再合并。
29. **要清空 Redis 必须先停 Server。** Server 启动时会在 Redis 里建 `events` 流和各个消费组；启动之后再 `FLUSHALL`，
    会把它们擦掉，3.6.x 和 3.9.6 的消费者都会罢工（流不再裁剪、订阅者收不到事件）。顺序是：停服 → 清 → 启动。
30. **“饱和”和“版本差异”要分开看。** 调度负载（每组 3000 个 Deployment）叠加事件风暴时，所有组的 POST 延迟都是秒级，
    那是单进程被占满，不能拿来比较 prefect-redis 的版本；同口径的延迟对比要在不带调度负载的空栈上做（`make run-redis-storm`）。

## 已知限制

- 压测器只覆盖 Server 侧的 HTTP / WebSocket 路径，不含真实 Worker、Flow 执行和日志写入（`/api/logs/`）流量
  （迁移演练的 PG-5 除外，那一轮用的是真实 SDK 和 Worker）。所以“调度负载下 3.6.8 的增长”是不是线上那个泄漏，
  要用线上的接口流量画像重放，或在线上进程里跑 `memray_launch.py` 验证。
- 3.6.8 的增长定位到 pydocket 0.16 的 Lua 路径，隔离基准能复现；但“分配器为什么留着内存不还”只到现象这一层
  （glibc 堆的空闲部分在涨），没有更低层的证据——memray 的原生跟踪在完整 Server 上会段错误。它贴近内存上限时会出现
  整段 5 秒无响应，原因也没有查。
- 3.9.6 的事件订阅问题只做到“定位触发条件”：没有读到有问题的那段源码，没有确认是哪一行在往死连接里写，也不知道后续版本
  是否会修。压测里的异常断开是人为的（一半的连接直接断 TCP）；真实环境里这种情况有多常见没有数据。
- 事件通路的消费者吞吐只测了几个点。停压后的自愈时间两天差别很大（12-05 是 40 秒内一次裁剪排空，12-06 纯内存那组是
  约 11 分钟慢慢排空），原因没有查清：这两天之间 Redis 开了 AOF、宿主机也更忙。
- 升级对比的窗口只有 30～60 分钟，而且是合成负载；新版本“走平”是指在窗口内斜率趋近 0，没有跑过天级的 soak。
  `prefect-redis` 0.4.0（2026-12-02 发布）没有测。
- 所有 Server 都跑在单个容器里、单进程 uvicorn；`--workers > 1` 和拆分部署没有测。
- 事件通路的消费者吞吐只测了 200 ev/s（跟得上）和 1000 ev/s（掉队）两个点，3.5 KB 事件下的上限在两者之间。
- 每轮实验都会往 PostgreSQL 里写不少数据：200 ev/s × 20 分钟的事件风暴让每个库涨约 1.2 GB，3000 个 Deployment
  的一轮会产生约 25 万个 Flow Run。`make down` 会连同匿名卷一起清掉。
- 每个 WS 订阅者都收全量事件流（与官方 `PrefectEventSubscriber` 的默认行为一致）：默认 5 个订阅者 × 200 ev/s ×
  约 4 KB ≈ 每个 Server 4 MB/s 的下行序列化开销，这部分 CPU 成本两侧都有。
- `make smoke` 只有 50 ev/s × 2 分钟，用来验证链路，不会触发内存问题。
- 图内文字为英文（不依赖本机是否安装中文字体），中文摘要在 `report.txt`。
- 拆分部署（`prefect server start --no-services` + `prefect server services start` 两个容器）未提供编排，
  需要时可基于 `docker-compose.yml` 自行扩展。

## 清理

```bash
make down     # 停止并删除容器及其匿名卷（PostgreSQL / Redis 数据随之清空）
make clean    # down + 清空 data/current
make purge    # clean + 删除实验镜像
```

迁移演练是独立的 compose 项目，单独清理：`pg_migration/cleanup.sh`（删容器和数据卷，保留快照和实验输出）。
