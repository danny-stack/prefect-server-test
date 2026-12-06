-- PostgreSQL 仅在数据目录首次初始化时执行本目录下的脚本（docker-entrypoint-initdb.d）。
-- 这里建互相独立的库，保证各组的数据互不干扰：
--   prefect_mem    -> server-mem        （对照组 A，纯内存模式）
--   prefect_redis  -> server-redis      （实验组 B，Redis 8.0）
--   prefect_3629   -> server-mem-3629   （C 组，3.6.29 纯内存）
--   prefect_396    -> server-mem-396    （D 组，3.9.6 纯内存）
--   prefect_redis_3629 -> server-redis-3629 （F 组，3.6.29 + prefect-redis 0.2.11）
--   prefect_redis_396  -> server-redis-396  （E 组，3.9.6 + prefect-redis 0.3.2）
--
-- 不在顶层预装 pg_trgm：扩展是库级的，而且各 Server 首次启动时的迁移会自己安装；
-- “非 superuser 账号能否装扩展”属于 pg_migration/ 的迁移演练，不在压测库里污染结论。
CREATE DATABASE prefect_mem;
CREATE DATABASE prefect_redis;
CREATE DATABASE prefect_3629;
CREATE DATABASE prefect_396;
CREATE DATABASE prefect_redis_3629;
CREATE DATABASE prefect_redis_396;
