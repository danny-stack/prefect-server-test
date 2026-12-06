-- PostgreSQL 仅在数据目录首次初始化时执行本目录下的脚本（docker-entrypoint-initdb.d）。
-- 这里建两个互相独立的库，保证对照组 / 实验组的数据互不干扰：
--   prefect_mem    -> server-mem   （对照组 A，纯内存模式）
--   prefect_redis  -> server-redis （实验组 B，Redis 8.0）
CREATE DATABASE prefect_mem;
CREATE DATABASE prefect_redis;
