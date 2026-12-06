"""微基准：在 memory:// Docket（进程内的 Redis 后端）上反复执行 Lua 脚本，看 RSS 是走平还是上涨。

在任意 Server 镜像里运行（把本文件挂载进去，每轮 2 万次，共 12 轮，约 1～2 分钟）：

    docker run --rm -v "$PWD/telemetry/docket_bench.py:/bench.py:ro" --entrypoint python <image> /bench.py
    docker run --rm -v "$PWD/telemetry/docket_bench.py:/bench.py:ro" --entrypoint python <image> /bench.py 50000

背景：调度时 Docket 每次入队、认领、释放锁都是一次 EVALSHA。3.6.8 用的 pydocket 0.16 在 fakeredis 上每次调用都要
重建回调、新建 KEYS / ARGV 表再交给 Lua（docket/_redis.py 的 patched_eval），3.6.29 换成的 pydocket 0.19 把回调
改成只设一次。本脚本只跑这一条路径，不带 Scheduler、数据库和消息层。

每次调用后 await asyncio.sleep(0) 让事件循环转一圈；不让出的话，每次调用取消的 asyncio Handle 会堆在 loop._ready 里，
看起来像每次调用都在漏对象，那是基准自己造成的假象（空闲几秒后就回落）。

2026-12-06 的结果（每轮 2 万次 × 12 轮）：
    pydocket 0.16（Prefect 3.6.8）   RSS 45 -> 89～94 MB，分几级台阶上涨，三次重复一致；
                                    Python 对象数在 5.7 万～15 万之间波动、不累积；Lua 堆只有 3～27 KB；强制 Lua full GC 前后不变
    pydocket 0.19（Prefect 3.6.29）  RSS 45 MB、对象数 58,451，全程不变
    burner-redis（Prefect 3.9.6）    RSS 全程不变
也就是说 3.6.8 的增长不需要 Scheduler 就能复现，而且不是“活着的对象在累积”：留不住对象，内存却收不回来。
"""
from __future__ import annotations

import argparse
import asyncio
import gc
import importlib

KEYS_AND_ARGS = ([b"docket:bench"], [b"arg1", b"arg2", b"arg3"])


def rss_mb() -> float:
    with open("/proc/self/status") as handle:
        for line in handle:
            if line.startswith("VmRSS:"):
                return int(line.split()[1]) / 1024
    return 0.0


async def make_evalsha(url: str):
    """按 pydocket 的版本返回 (await evalsha(), 后端说明, 取这个实例 LuaRuntime 的函数或 None)。

    LuaRuntime 是第一次执行脚本时才建的，所以要等预热之后再取。
    """
    import redis.asyncio as aioredis

    docket_redis = importlib.import_module("docket._redis")
    try:
        client = await importlib.import_module("docket._redis_memory").get_or_create_memory_client(url)  # pydocket 0.27
        loaded = client.script_load("return KEYS[1]")
        if hasattr(loaded, "__await__"):
            loaded = await loaded
        evalsha = lambda: client.evalsha(loaded, 1, *KEYS_AND_ARGS[0], *KEYS_AND_ARGS[1])
        return evalsha, "burner-redis（pydocket 0.27，不经过 LuaRuntime）", lambda: None
    except ImportError:
        pass

    if hasattr(docket_redis, "connection_pool_from_url"):  # pydocket 0.16（Prefect 3.6.8）
        pool = await docket_redis.connection_pool_from_url(url)
        backend = "pydocket 0.16（回调每次重建）"
    else:  # pydocket 0.19（Prefect 3.6.29）
        pool = await docket_redis.RedisConnection(url)._connection_pool_from_url()
        backend = "pydocket 0.19（回调只设一次）"
    client = aioredis.Redis(connection_pool=pool)
    script = client.register_script(b"return KEYS[1]")
    evalsha = lambda: script(keys=KEYS_AND_ARGS[0], args=KEYS_AND_ARGS[1], client=client)
    return evalsha, backend, lambda: getattr(pool.connection_kwargs.get("server"), "_lua_runtime", None)


async def main() -> int:
    parser = argparse.ArgumentParser(description="memory:// Docket 上反复 EVALSHA 的 RSS 走势微基准。")
    parser.add_argument("--per-round", type=int, default=20_000, help="每轮多少次调用（默认 2 万）")
    parser.add_argument("--rounds", type=int, default=12, help="跑几轮（默认 12；跑到一半会强制一次 Lua full GC）")
    parser.add_argument("--url", default="memory://")
    args = parser.parse_args()

    evalsha, backend, lua_runtime_of = await make_evalsha(args.url)
    for _ in range(2_000):
        await evalsha()
    gc.collect()

    lua = lua_runtime_of()
    lua_collect = lua.eval("function() return collectgarbage('collect') end") if lua is not None else None
    lua_count = lua.eval("function() return collectgarbage('count') end") if lua is not None else None
    lua_kb = lambda: f"{lua_count() / 1024:5.0f} KB" if lua_count else "    n/a"
    print(f"{backend}；起点 RSS {rss_mb():.1f} MB，gc 对象 {len(gc.get_objects()):,}，Lua 堆 {lua_kb()}")

    calls = 0
    for round_no in range(1, args.rounds + 1):
        for _ in range(args.per_round):
            await evalsha()
            await asyncio.sleep(0)
        calls += args.per_round
        note = ""
        if round_no == args.rounds // 2 and lua_collect is not None:
            lua_collect()
            lua_collect()
            note = "  <- 强制 Lua full GC 后"
        gc.collect()
        print(
            f"  第 {round_no:2d} 轮（累计 {calls:>8,} 次）：RSS {rss_mb():6.1f} MB，"
            f"gc 对象 {len(gc.get_objects()):>8,}，Lua 堆 {lua_kb()}{note}"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
