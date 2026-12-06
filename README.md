# prefect-368-redis8-lab

把 Prefect 3.6.8 Server 的内存问题压缩到 30 分钟内观察，并给出**对照组 A（纯内存）vs 实验组 B（Redis 8.0）**
的可量化 A/B 对照证据，用来判断“线上 Server 跑一周后内存爆掉，把消息总线 / Docket 迁到 Redis 能不能解决”。

两个 Server 共用同一个镜像、同样的容器内存上限（默认 768 MiB）、同一 PostgreSQL 实例里的两个独立库；
统一压测器向两侧注入**逐字节相同**的事件与调度流量，采集器同步记录容器 RSS 与 Redis 内部指标。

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
| `postgres` | `postgres:16-alpine` | 首次启动自动建 `prefect_mem` / `prefect_redis` 两库 |
| `redis` | `redis:8.0-alpine` | `maxmemory 512mb` + `noeviction`，关闭 RDB，宿主机 `6379` |

版本约束：`prefect-redis` 从 0.2.12 起要求 `prefect>=3.7.4`，所以锁定 `prefect==3.6.8` 时
最高只能装 `0.2.11`（已对照 PyPI 元数据确认）。

```
loadgen/ (宿主机) ──同一批事件 / 心跳──▶ server-mem    (A) ──▶ prefect_mem
                 └─────────────────────▶ server-redis (B) ──▶ prefect_redis
                                                   └──▶ redis: DB0 事件总线 · DB1 Docket
telemetry/collector.py ──▶ Docker Engine API (容器 RSS / 重启 / OOM) + redis-py (水位 / 消费组)
```

## 快速开始

```bash
make venv build up     # 宿主机虚拟环境 + 实验镜像 + 双栈（等两个 Server 通过健康检查）
make versions          # 确认 Version: 3.6.8，并列出 prefect-redis: 0.2.11
make smoke             # 可选：约 4 分钟的端到端冒烟，产出 data/current/report.png
```

前提：Docker（含 Compose v2）与 Python ≥ 3.11。有 `uv` 时用它建虚拟环境，否则回退到 `python3 -m venv`。
压测器和采集器跑在宿主机上，本机**不需要**安装 prefect。

## 正式实验流程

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
| `make collect` | `telemetry/collector.py` | 容器 RSS / 重启 / OOM + Redis 内存 / 水位 / 消费组 / 键数 | 5s 间隔 | `COLLECT_ARGS="--interval 2"` |

双栈开关（对 `make up` / `make config` 生效）：`MEM_LIMIT=512m`（两 Server 内存上限）、
`REDIS_MAXMEMORY=256mb`、`TRIM_IDLE_THRESHOLD=60`（消费组闲置多久算不活跃，不是保留时长，见修正第 16 条）、
`TRIM_EVERY=15`（流裁剪周期，秒）、
`DOCKET_URL=memory://`（“只迁事件队列、漏迁 Docket”的对照轮次），以及端口 `MEM_PORT` / `REDIS_STACK_PORT` / `REDIS_PORT`。

## 输出文件（`data/current/`）

| 文件 | 来源 | 关键列 |
| --- | --- | --- |
| `metrics.csv` | collector | `server_mem_rss_mb`、`server_redis_rss_mb`、`*_anon_mb`、`*_restart_count`、`*_oom_count`、`redis_used_mem_mb`、`redis_events_xlen`、`redis_ephemeral_groups`、`redis_docket_keys` 等 |
| `event_storm.csv` | event_storm | 每 5s：`{mem,redis}_eps`、`_p50_ms` / `_p95_ms`、`_err`、`_skipped`、`_ws_rxps` 等 |
| `deployment_churn.csv` | deployment_churn | 每 5s：`{mem,redis}_hb_ok` / `_hb_err` / `_hb_p95_ms`、`_runs_scheduled`、`_runs_late` |
| `chaos_kills.csv` | chaos_kill | `ts_kill`、`ts_recovered`、`downtime_s`、`auto_restarted` |
| `report.png` / `report.txt` | plot_report | A/B 曲线图 + 可量化的文字摘要（峰值、末值、后 50% 斜率、OOM 次数…） |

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

## 已知限制

- 压测器只覆盖 Server 侧的 HTTP / WebSocket 路径，不含真实 Worker、Flow 执行和日志写入（`/api/logs/`）流量。
  所以“调度负载下对照组的增长”是不是线上那个泄漏，要用线上的接口流量画像重放，或在线上进程里用 memray 验证。
- 对照组进程内具体是哪块结构在涨没有定位；它贴近内存上限时会出现整段 5 秒无响应，原因也没有查。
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
