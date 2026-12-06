# Prefect Server 的 PostgreSQL 迁移演练：3.6.8 → 3.9.6 / 3.6.29

在带真实体量数据的 3.6.8 脏库快照上演练扩展权限、迁移耗时与锁、多副本并发迁移、回滚 RTO、Client / Worker 混跑，
把结论沉淀成可直接照着做的生产升级与回滚 Runbook。和压测环境完全隔离：独立的 PostgreSQL 16 容器、独立的 compose 项目。

实验输出在 `data/pg-migration/<实验名>/`（`*_summary.txt` 是结论，`timings.csv` 是逐步耗时，`logs/` 是原始日志）。

## 结论速览

| 实验 | 问题 | 结论 |
| --- | --- | --- |
| PG-1 | 普通账号能不能升级 | **能，但必须是所有表的 owner。** 只给 DML 权限会在第一条迁移上报 `must be owner of table flow_run`。库里缺 `pg_trgm` 不会挡住升级，但 7 个 trigram 索引会一直缺失，升级前后要查 |
| PG-2 | 带数据迁移要多久、锁不锁 | 4.8 GB 的库：→ 3.6.29 用 9.5 秒（2 条迁移），→ 3.9.6 用 16.5 秒（11 条迁移），最长语句 3.5 秒。索引全是 `CONCURRENTLY` 建的，不挡读写；唯一要独占锁的 `ALTER TABLE log` 排队时会把 `log` 表的读写全部堵住。**两个版本管超时的环境变量不同** |
| PG-3 | 多副本同时自动迁移 | **会死锁**：两个副本同时建同一个索引，`deadlock detected`，输的一方重启；重启后迁移“成功”，但留下一个 **INVALID 索引**且不会自愈。先单进程迁移、再关掉自动迁移起多副本则 0 报错 |
| PG-4 | 怎么回滚 | 直接降镜像起不来（`Can't locate revision`）；`downgrade` 可以回（4.6 秒）；从备份恢复的端到端 RTO 实测 **48 秒**（4.8 GB 的库） |
| PG-5 | 新旧版本能不能混跑 | **先升 Server、再升 Client / Worker 没问题**：3.6.8 的 SDK + Worker 连 3.9.6 的 Server 六项检查全过。反过来不行：3.9.6 的 Worker 连 3.6.8 的 Server 时事件入站 WebSocket 的握手失败，Flow Run 直接 CRASHED |

## 怎么跑

```bash
make venv build                                   # 需要仓库根目录的 3.6.8 实验镜像
./pg_migration/seed.sh                            # 约 25 分钟：造脏库并导出 snapshots/baseline_368.dump
./pg_migration/run_all.sh                         # 约 40 分钟：PG-1 ～ PG-5 依次跑；也可单独跑某个 pgN_*.sh
./pg_migration/cleanup.sh                         # 清掉容器和数据卷（快照和 data/pg-migration/ 的输出保留）
```

| 文件 | 作用 |
| --- | --- |
| `docker-compose.yml` | 项目 `prefect-pg-migration`：`postgres`（预加载 `pg_stat_statements`，`log_lock_waits=on`）、`server-368` / `server-3629` / `server-396` / `server-396-b`、`client-368` / `client-396` |
| `seed.sh`、`seed_bulk.sql`、`clients/sdk_setup.py` | 造脏库：真实 Worker 跑 150 个最小 Flow，3000 个 Deployment 的调度压测，500 ev/s 的事件风暴，再用 SQL 补灌。中途失败可 `SEED_RESUME=1` 从失败的那一步续跑 |
| `flows/minimal_flow.py` | 最小 Flow：参数、5 个 Task、1 个子 Flow、几十行日志。两个版本的 SDK 都能跑 |
| `clients/compat_check.py` | PG-5 的全链路检查，每一步输出一行 `PASS` / `FAIL` |
| `clients/ws_probe.py` | PG-5 的补充探针：只订阅、事件走 REST 发，用来区分“订阅通道不兼容”和“事件没发出去” |
| `clients/rest_noise.py` | 只走 REST 往 Server 写一批 Flow Run 和事件（PG-4 造“升级后的新数据”） |
| `lib.sh` | 公共函数：`restore_db` / `migrate` / `run_server` / `wait_ready` / `start_lock_log` / `summarize_locks` / `revision_chain` / `invalid_indexes` 等 |
| `pg1_permissions.sh` … `pg5_mixed.sh` | 五个实验，头部的注释写了各自验证什么 |
| `snapshots/baseline_368.dump` | 3.6.8 脏库快照（`pg_dump -Fc`，754 MB，不入库） |

约定：要迁移的库一律从快照还原（`pg_restore -j 4 --no-owner`，本机 38～75 秒）；判断 Server 就绪用
`POST /api/deployments/count` 返回 200（`/api/health` 不查库）；锁情况用 `psql \watch` 每 250 毫秒采一次
`pg_locks` / `pg_stat_activity`，写进独立的小库 `mig_lock_log`。所有耗时都是单次采样，机器还同时跑着别的实验。

## 脏库快照里有什么

| 表 | 行数 | 体积 |
| --- | ---: | ---: |
| `events` | 1,096,958 | 2,241 MB |
| `event_resources` | 3,617,517 | 1,003 MB |
| `task_run` | 238,207 | 526 MB |
| `flow_run` | 248,600 | 406 MB |
| `task_run_state` | 240,874 | 321 MB |
| `flow_run_state` | 262,941 | 188 MB |
| `log` | 249,683 | 132 MB |
| `deployment` | 3,002 | 2.6 MB |

库体积 4,832 MB，`alembic_version = 9e83011d1f2a`（3.6.8 的 head），还原后约 3.9 GB。`task_run` / `task_run_state` / `log`
的一部分来自真实 Worker，其余按真实行的形态用 SQL 补灌；压测用的 3000 个 Deployment 的定时已全部暂停，
另有 2 个存量 Deployment（`minimal-flow/legacy-minimal`、`minimal-flow/legacy-nightly`）留在库里给 PG-5 用。

顺带一个和迁移无关、但和容量有关的观察：事件风暴提交了 30 万条事件，库里只落了约 6.4 万条——3.6.8 的纯内存 Server
在 500 ev/s 下丢了 253,848 条（日志里是 `Subscription queue is full, dropping message for topic='events'`），
和根目录 README 里 12-05 的结论一致。快照里其余的 `events` 是按真实行复制出来的。

## PG-1：版本与扩展权限

用非 superuser 的普通账号 `app_user`（模拟云 RDS 的应用账号）执行 `prefect server database upgrade -y`，目标都是 3.9.6。

| 场景 | 结果 | 关键报错 |
| --- | --- | --- |
| A. DBA（superuser）预装 `pg_trgm`，库和对象归 `app_user` | **成功**，21.5 秒 | 还原时有 1 行无害报错：`ERROR: must be owner of extension pg_trgm`（语句是 `COMMENT ON EXTENSION pg_trgm`） |
| A2. 库归 `app_user`，`pg_trgm` 由它自己装 | **成功**，22.0 秒，还原 0 报错 | 无（`pg_trgm` 是 trusted extension，库属主能自己装） |
| B. 库里没有 `pg_trgm`（`DROP EXTENSION pg_trgm CASCADE`） | 迁移“成功”，23.1 秒 | 升级后 `pg_trgm` 仍然不存在，7 个 `trgm_ix_*` 索引全部缺失 |
| C1. 对象归 superuser，`app_user` 没有任何权限 | 失败，10.8 秒，alembic 没动 | `InsufficientPrivilegeError: permission denied for table alembic_version`（`SELECT alembic_version.version_num FROM alembic_version`） |
| C2. 对象归 superuser，只给 `app_user` 运行期的 DML 权限 | 失败，8.6 秒，alembic 没动 | `InsufficientPrivilegeError: must be owner of table flow_run`，发生在第一条迁移 `a1b2c3d4e5f6`（`2026_02_19_200000_add_scheduler_schedule_id_index.py` 第 20 行） |
| C3. 同一个库改由 superuser 升级 | 成功，17.9 秒 | — |
| D. 3.9.6 从空库建表 | PostgreSQL 13 上 14.3 秒，PostgreSQL 16 上 15.3 秒，都成功 | 只验证了建表，没有版本门槛被触发 |

1. 3.6.8 → 3.9.6 的 11 条迁移里没有一条需要新建扩展，`pg_trgm` 只在 2022 年的旧迁移里用过。所以缺扩展不会让升级失败，
   **反而更危险**：没人报错，但按名称模糊搜索的索引没了。
2. 执行迁移的账号必须是表的 owner。RDS 这类“主账号建库、应用账号跑服务”的形态，要么用主账号迁移，要么先把表都转给应用账号。

## PG-2：带数据的单进程升级

| 目标 | 迁移数 | 耗时 | WAL | 库体积 | 体积增量最大的表 |
| --- | ---: | ---: | ---: | --- | --- |
| 3.6.8 → 3.6.29 | 2 | **9.5 秒** | +23 MB | 3,924 → 3,946 MB | `flow_run` +20.5 MB |
| 3.6.8 → 3.9.6 | 11 | **16.5 秒** | +109 MB | 3,924 → 4,040 MB | `event_resources` +90 MB、`flow_run` +24 MB |

耗时含一次性容器的启动。3.9.6 的 11 条迁移：

```
a1b2c3d4e5f6  Add expression index for per-schedule scheduler query
09a9e091e578  Add composite index on task_run(state_type, start_time)          ← 3.6.29 的 head
7218aad17905  Add CHECK constraint preventing block_document_reference self-references
bad1e352c597  Add index on event_resources(occurred)
50737cdaee36  Add index on event_resources(event_id)
9e9dadc36797  Add index on flow_run(deployment_id)
c8d5f2a71b3e  Rebuild an invalid event_resources(occurred) index
d4a7e1c93f52  Add index on flow_run(state_type, coalesce(start_time, expected_start_time))
e7f54680bce3  Add automation_held_event table
91e2b8f3d6a4  observed state covering indexes（PostgreSQL 上是空操作）
eabe8d83132d  Add worker ID to logs                                          ← 3.9.6 的 head
```

**锁**：新索引都是 `CREATE INDEX CONCURRENTLY IF NOT EXISTS`，只拿 `SHARE UPDATE EXCLUSIVE`，读写都不挡。
最长的几条：`ix_event_resources__occurred` 3,486 毫秒、`ix_event_resources__event_id` 3,175 毫秒、
`ix_flow_run__schedule_id_scheduler` 910 毫秒。两条 `ALTER TABLE` 的 `ACCESS EXCLUSIVE` 都不到 100 毫秒。
唯一的锁等待是并发建索引等 autovacuum 手里 `event_resources` 上的锁，200.9 毫秒后 autovacuum 自己让路了。

**迁移超时——两个版本的变量不一样：**

| 版本 | 管迁移语句超时的设置 | 默认 |
| --- | --- | --- |
| 3.6.29 | `PREFECT_SERVER_DATABASE_TIMEOUT`（就是普通语句的超时，迁移没有豁免） | 10 秒 |
| 3.9.6 | `PREFECT_SERVER_DATABASE_MIGRATION_TIMEOUT` | 不限 |

| 实测 | 结果 |
| --- | --- |
| → 3.9.6，迁移超时 1 秒 | 第 4 条迁移 `bad1e352c597` 的建索引被掐断：`TimeoutError`，alembic 停在 `7218aad17905`，留下 INVALID 索引 `ix_event_resources__occurred`。不设超时续跑 14.0 秒完成，这个索引被后面的 `c8d5f2a71b3e` 修好 |
| → 3.9.6，迁移超时 0.3 秒 | 第 1 条迁移 `a1b2c3d4e5f6` 被掐断，alembic 停在起点。续跑 13.8 秒到了 head，**但 `ix_flow_run__schedule_id_scheduler` 仍然是 INVALID** |
| → 3.6.29，`PREFECT_SERVER_DATABASE_TIMEOUT=1` | 成功，但最长语句 910 毫秒，已经贴着上限 |

7 条并发建索引的迁移里只有 4 条带“发现 INVALID 就重建”的逻辑，最早的两条
（`ix_flow_run__schedule_id_scheduler`、`ix_task_run__state_type_start_time`）没有——这两个索引一旦被打断就是永久 INVALID。
另外 3.6.29 的迁移用的是默认 10 秒的语句超时：库再大一些，建索引超过 10 秒就会被掐断。

**被长事务挡住**（长事务在读 `log` 表、不提交）：

| 形态 | 行为 |
| --- | --- |
| 长事务从迁移一开始就在，不设超时 | 第一条并发建索引等那个事务结束（`still waiting for ShareLock on virtual transaction …`），等了 61.9 秒；期间对 `log`、`flow_run` 的普通查询不受影响（0.4 秒）。长事务结束后迁移继续，总共 84.6 秒完成 |
| 最后一条 `ALTER TABLE log ADD COLUMN worker_id` 排在读 `log` 的长事务后面，不设超时 | **`log` 表整个被堵住**：`still waiting for AccessExclusiveLock on relation … (log)`，排队期间对 `log` 的查询和写入都跟着等，直到各自超时（`canceling statement due to statement timeout`）。长事务 71.3 秒后结束，迁移才继续 |
| 同上，迁移超时 16 秒 | 等锁 16.0 秒后迁移报 `TimeoutError` 退出，alembic 停在上一条；进程一退出，对 `log` 的查询立刻恢复（0.4 秒）。不设超时续跑 7.8 秒完成 |

16 秒是按实测最长语句（3.5 秒）的 2 倍再加 10 秒取的。也就是说：并发建索引只怕“旧事务不来结束”；
`ALTER TABLE` 排队时会把那张表的读写一起拖下水。两种情况都是旧 Server 的“idle in transaction”连接造成的——
所以迁移前要先停旧 Server 并踢掉连接，再给迁移设一个合理的超时兜底。

## PG-3：多副本并发迁移

竞态场景跑了两次，结论一致，输的一方会换：

| 场景 | 结果 |
| --- | --- |
| 两个 3.9.6 副本同时启动，启动时自动迁移开着 | 两个副本同时执行 `CREATE INDEX CONCURRENTLY … ix_flow_run__schedule_id_scheduler`，PostgreSQL 报 `deadlock detected`（`asyncpg.exceptions.DeadlockDetectedError`），其中一个副本 `Application startup failed. Exiting.` 后重启（两次分别重启 2 次和 1 次）。重启后 alembic 到了 head，两副本都能查库，**但 `ix_flow_run__schedule_id_scheduler` 是 INVALID 索引**——`IF NOT EXISTS` 看到它存在就跳过了 |
| SOP：先单进程升级（16.1 秒）→ `PREFECT_SERVER_DATABASE_MIGRATE_ON_START=false` → 两副本同时启动 | 11.9 秒后 2/2 个副本能查库，启动日志 0 报错、0 重启，没有 INVALID 索引 |

死锁现场（PG 服务端日志）：进程 11456 等 11457 的虚拟事务，11457 等 11456 手里 `flow_run` 上的 `SHARE UPDATE EXCLUSIVE`，
两边跑的是同一条建索引语句。第 1 次运行里还出现过一方在 `REINDEX INDEX CONCURRENTLY ix_flow_run__state_type_coalesce_start_time`、
另一方正在建同一个索引的死锁。

## PG-4：回退与备份恢复

升级到 3.9.6 并由 3.9.6 的 Worker 跑了 30 个 Flow Run（全部 Completed，`log.worker_id` 有 60 行非空）之后：

| 做法 | 结果 |
| --- | --- |
| 直接把镜像降回 3.6.8，启动时自动迁移开着 | **起不来**：`alembic.util.exc.CommandError: Can't locate revision identified by 'eabe8d83132d'` → `Application startup failed. Exiting.`，容器以 exit 3 退出（K8s 下会 CrashLoopBackOff）。库没有被改动 |
| 直接降回 3.6.8，关掉启动时自动迁移（`PREFECT_SERVER_DATABASE_MIGRATE_ON_START=false`） | 能起来、能查库，冒烟（注册 5 个 Deployment + 20 秒心跳，80 次心跳 0 失败）0 报错。只验证了注册和心跳；新列、新表的语义 3.6.8 并不认识，不是受支持的组合 |
| 用 3.9.6 执行 `prefect server database downgrade -y -r 9e83011d1f2a` | **成功**，4.6 秒，`eabe8d83132d → 9e83011d1f2a`，`log.worker_id` 列被删掉；之后 3.6.8 能在这个库上启动 |
| 从快照恢复（停服务 → 踢连接 → 删库重建 → `pg_restore -j 4` → 拉起 3.6.8） | 见下表，端到端 **48.2 秒** |

| 步骤 | 耗时 |
| --- | ---: |
| 停服务 | 1.7 秒 |
| 踢连接（`pg_terminate_backend`） | 0.2 秒 |
| 删库重建 | 1.1 秒 |
| `pg_restore -j 4`（754 MB 的 dump → 3.9 GB 的库） | 38.5 秒 |
| 拉起 3.6.8 到能查库 | 6.7 秒 |
| **端到端 RTO** | **48.2 秒** |

## PG-5：Client / Worker 混跑

`clients/compat_check.py` 六步：注册新 Deployment、对升级前就存在的旧 Deployment 发起 Flow Run（由同版本的 Worker 执行）、
对新 Deployment 做同样的事、在本进程里直接运行 Flow、发 20 条事件再读回、用 SDK 的 `PrefectEventSubscriber` 订阅
`/api/events/out` 并等一条事件。先各跑一组“同版本连同版本”的基线，确认检查脚本本身没问题。

| 场景 | register | 旧 Deployment 执行 | 新 Deployment 执行 | 本地运行 | events | websocket 订阅 |
| --- | --- | --- | --- | --- | --- | --- |
| 基线：3.6.8 → 3.6.8 | PASS | PASS | PASS | PASS | PASS 20/20 | PASS |
| 基线：3.9.6 → 3.9.6 | PASS | PASS | PASS | PASS | PASS 20/20 | PASS |
| **旧连新：3.6.8 的 SDK + Worker → 3.9.6 Server** | PASS | PASS | PASS | PASS | PASS 20/20 | PASS |
| **新连旧：3.9.6 的 SDK + Worker → 3.6.8 Server** | PASS | **FAIL：CRASHED** | **FAIL：CRASHED** | PASS | **FAIL：读回 0 条** | **FAIL：20 秒内没收到** |

“新连旧”的失败点只有一个：**事件入站 WebSocket（`/api/events/in`）的握手**，没有出现 422。

- 3.6.8 的服务端（`prefect/server/api/events.py` 的 `stream_events_in`）把 3.9.6 客户端发来的认证帧
  `{"type": "auth", "token": null}` 当成 `Event` 去校验，报 `pydantic_core._pydantic_core.ValidationError: 4 validation errors for Event`，
  然后不发 close 帧直接断开。
- 3.9.6 客户端侧：`EOFError: unexpected end of stream` → `websockets.exceptions.ConnectionClosedError: no close frame received or sent` →
  `Exception: Unable to authenticate to the event stream.`。Worker 因此报 `Failed to submit flow run … to infrastructure`，
  两个 Flow Run 直接被标成 CRASHED，Task 没有执行。
- SDK 发事件走的是同一条入站通道（`Service 'EventsWorker' failed with 20 pending items`），所以事件读回 0 条；
  “websocket 订阅”那一步失败只是因为测试事件根本没发出去——补充探针（`clients/ws_probe.py`）里 3.9.6 只做订阅、
  事件用 REST 发给 3.6.8，订阅者是能收到的，**订阅通道本身兼容**。
- 3.9.6 的客户端一连上旧 Server 就会提示 `Your Prefect server is running an older version of Prefect than your client`。

## 生产升级 Runbook（3.6.8 → 3.9.6）

适用：Server 以多副本运行、数据库是 PostgreSQL、迁移账号不是 superuser。保守升级到 3.6.29 的流程相同，只有两处不同：
2 条迁移、没有 `ALTER TABLE`；超时变量是 `PREFECT_SERVER_DATABASE_TIMEOUT`（见 PG-2）。

**0. 升级前检查**

```sql
-- 当前版本：期望 9e83011d1f2a（3.6.8）
SELECT version_num FROM alembic_version;
-- 迁移账号必须是所有 Prefect 表的 owner：期望 0 行
SELECT tablename, tableowner FROM pg_tables WHERE schemaname = 'public' AND tableowner <> current_user;
-- 7 个 trigram 索引都在（缺了说明 pg_trgm 被摘过，升级不会帮你补）
SELECT count(*) FROM pg_indexes WHERE indexname LIKE 'trgm_ix_%';      -- 期望 7
-- 没有 INVALID 索引：期望 0 行
SELECT indexrelid::regclass FROM pg_index WHERE NOT indisvalid;
```

**1. 备份**：`pg_dump -Fc`（本机 4.8 GB 的库导出后 754 MB）。记下耗时，这是回滚 RTO 的大头。

**2. 停旧 Server 并踢连接**（所有副本）。

```sql
SELECT pg_terminate_backend(pid) FROM pg_stat_activity
WHERE datname = current_database() AND pid <> pg_backend_pid();
```

不停的话，旧 Server 的 “idle in transaction” 连接会让迁移一直等，`ALTER TABLE` 排队时还会把 `log` 表的读写堵住（PG-2）。

**3. 单进程迁移**（只跑一个实例，不要让每个副本自己迁）：

```bash
# → 3.9.6：独立的迁移超时，按“最长语句的 2～3 倍”往上取（本机最长 3.5 秒）
PREFECT_SERVER_DATABASE_MIGRATION_TIMEOUT=120 prefect server database upgrade -y

# → 3.6.29：没有独立的迁移超时，迁移受普通语句超时约束（默认 10 秒），要把它调大
PREFECT_SERVER_DATABASE_TIMEOUT=120 prefect server database upgrade -y
```

超时设得太小会把并发建索引掐断并留下 INVALID 索引（见第 4 步）。

**4. 验证**：`alembic_version` 是目标版本的 head（3.9.6 是 `eabe8d83132d`，3.6.29 是 `09a9e091e578`）；
上面那条 INVALID 索引查询是 0 行。有的话先删掉再重建（`CREATE INDEX IF NOT EXISTS` 会跳过同名索引，不能用它修）：

```sql
DROP INDEX CONCURRENTLY ix_flow_run__schedule_id_scheduler;
CREATE INDEX CONCURRENTLY ix_flow_run__schedule_id_scheduler
    ON flow_run (deployment_id, (created_by->>'id'), next_scheduled_start_time)
    WHERE state_type = 'SCHEDULED' AND auto_scheduled = true;
```

探活用能查库的接口（`POST /api/deployments/count` 返回 200）；`/api/health` 不查库，不能当就绪信号。

**5. 起新版 Server**：所有副本带 `PREFECT_SERVER_DATABASE_MIGRATE_ON_START=false` 启动。
不要依赖“启动时自动迁移”：两个副本同时迁会死锁并留下 INVALID 索引（PG-3）。

**6. 再升级 Client / Worker**。滚动升级的中间态（3.6.8 的 Worker + 3.9.6 的 Server）是安全的；
反过来（3.9.6 的 Worker 连 3.6.8 的 Server）会让 Flow Run 直接 CRASHED，不要出现这个组合。

**7. 留意升级后的两个变化**（来自本仓库的压测，见根目录 README）：3.9.6 每单位调度的 WAL 比 3.6.8 多约 10%；
如果还要配 Redis，3.9.6 + prefect-redis 0.3.2 在事件风暴下的行为和 3.6.x 明显不同，容量和告警要重新看。

## 回滚 Runbook

| 情况 | 做法 |
| --- | --- |
| 新版上线后出问题，要回 3.6.8，可以接受丢掉升级后写入的数据 | 停新版 Server → 踢连接 → 删库重建 → `pg_restore -j <并行度> <备份>` → 用 3.6.8 启动（自动迁移可以开着）。本机端到端 48 秒 |
| 不能丢数据 | 先用 3.9.6 执行 `prefect server database downgrade -y -r 9e83011d1f2a`（4.6 秒），再换回 3.6.8。回退会删掉新版加的列（如 `log.worker_id`），回退前再备份一次 |
| 只是镜像先回去了、库还是新 schema | 3.6.8 必须带 `PREFECT_SERVER_DATABASE_MIGRATE_ON_START=false` 才起得来；这只适合应急，尽快按上面两行处理 |
| 迁移中途失败（超时 / 死锁） | 查 INVALID 索引；不设超时重跑 `prefect server database upgrade -y` 即可续上（alembic 按已提交的迁移续跑），然后按第 4 步处理残留的 INVALID 索引 |

## 没有覆盖到的

- 库体量只有一个点（4.8 GB），索引建在窄列上。耗时里并发建索引占大头，它和表的大小成正比，更大的库按比例放大。
- 没有在生产级别的持续流量下迁移（PG-2 的“长事务”是人为造的），和 autovacuum 抢锁只在升级时顺带看到一次（200 毫秒）；
  PG 侧的 `lock_timeout` 对等锁行为的影响没有测。
- `downgrade` 只验证了“能回退、旧版能启动”，写入的新数据只有 30 个 Flow Run，没有逐表核对数据语义。
- PG-5 只测了一对版本（3.6.8 ↔ 3.9.6），中间版本（3.7.x、3.8.x）的 Client / Server 没有测；3.6.8 用的是本仓库的实验室镜像。
- PostgreSQL 门槛：只在 PG 13 和 PG 16 上各建了一次空库，没有测 PG 14 / 15，也没有测升级路径在 PG 13 上的行为。
- PG-3 的竞态只跑了两次，“会死锁并留下 INVALID 索引”两次都成立，但死锁位置和重启次数会变。
