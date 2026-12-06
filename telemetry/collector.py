"""容器 RSS + Redis 内部指标采样器：每 --interval 秒写一行 metrics.csv。

容器层走 Docker Engine API（unix socket），取的是与 `docker stats` 相同口径的工作集
（usage - inactive_file），同时记录匿名内存（anon）、重启次数和 OOM 次数；Redis 层用
redis-py 直连。不依赖 Prometheus / Grafana / cAdvisor。

列名约定：容器 server-mem -> server_mem_*，容器 server-redis -> server_redis_*。

用法：
    python telemetry/collector.py                       # 5s 间隔，Ctrl+C 停止
    python telemetry/collector.py --duration 45m        # 到时自动退出
    python telemetry/collector.py --interval 2 --out data/current/metrics.csv
"""
from __future__ import annotations

import argparse
import asyncio
import csv
import json
import math
import signal
import sys
import time
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit

import httpx
import redis.asyncio as aioredis
from redis.exceptions import RedisError, ResponseError

DEFAULT_OUT = "data/current/metrics.csv"
DEFAULT_REDIS_URL = "redis://:lab_redis_pwd@127.0.0.1:6379/0"
DEFAULT_CONTAINERS = "server-mem,server-redis"
MIB = 1024 * 1024


def parse_duration(text: str) -> float:
    """把 '90s' / '20m' / '1.5h' / '45' 解析成秒。"""
    units = {"s": 1.0, "m": 60.0, "h": 3600.0}
    raw = text.strip().lower()
    try:
        if raw and raw[-1] in units:
            return float(raw[:-1]) * units[raw[-1]]
        return float(raw)
    except ValueError:
        raise argparse.ArgumentTypeError(f"无法解析时长 {text!r}（示例：90s、20m、1.5h）") from None


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="采样双栈 Server 的容器内存与 Redis 内部指标，写入 CSV。")
    parser.add_argument("--interval", type=float, default=5.0, help="采样间隔，秒（默认 5）")
    parser.add_argument("--duration", type=parse_duration, default=None, help="采样时长，如 90s / 45m；不指定则一直采样到 Ctrl+C")
    parser.add_argument("--out", default=DEFAULT_OUT, help=f"输出 CSV 路径（默认 {DEFAULT_OUT}）")
    parser.add_argument("--containers", default=DEFAULT_CONTAINERS, help=f"要采样的容器名，逗号分隔（默认 {DEFAULT_CONTAINERS}）")
    parser.add_argument("--docker-socket", default="/var/run/docker.sock", help="Docker unix socket 路径")
    parser.add_argument("--redis-url", default=DEFAULT_REDIS_URL, help="Redis DB 0（事件总线）的连接 URL")
    parser.add_argument("--docket-url", default=None, help="Redis DB 1（Docket）的连接 URL；默认把 --redis-url 的库号换成 1")
    parser.add_argument("--stream", default="events", help="要盯水位的事件流键名（默认 events）")
    parser.add_argument("--quiet", action="store_true", help="不打印每个采样点的摘要行")
    args = parser.parse_args(argv)
    if args.interval <= 0:
        parser.error("--interval 必须是正数")
    if args.duration is not None and args.duration <= 0:
        parser.error("--duration 必须是正数")
    args.containers = [name.strip() for name in args.containers.split(",") if name.strip()]
    if not args.containers:
        parser.error("--containers 不能为空")
    if args.docket_url is None:
        parts = urlsplit(args.redis_url)
        args.docket_url = urlunsplit(parts._replace(path="/1"))
    return args


def utcnow_iso() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds").replace("+00:00", "Z")


def docker_client(socket_path: str) -> httpx.AsyncClient:
    # trust_env=False：Docker 走 unix socket，不应受本机 http_proxy 等环境变量影响
    return httpx.AsyncClient(
        transport=httpx.AsyncHTTPTransport(uds=socket_path),
        base_url="http://docker",
        timeout=httpx.Timeout(15.0, connect=5.0),
        trust_env=False,
    )


async def container_sample(docker: httpx.AsyncClient, name: str) -> dict[str, object]:
    """一个容器的内存 / 重启 / OOM 快照；容器没在运行时内存各列留空。"""
    inspect = await docker.get(f"/containers/{name}/json")
    inspect.raise_for_status()
    info = inspect.json()

    limit_bytes = info.get("HostConfig", {}).get("Memory") or 0
    row: dict[str, object] = {
        "running": int(bool(info["State"]["Running"])),
        "restart_count": info.get("RestartCount", 0),
        "oom_killed": int(bool(info["State"].get("OOMKilled"))),
        "limit_mb": round(limit_bytes / MIB, 1) if limit_bytes else None,
        "rss_mb": None,
        "anon_mb": None,
    }

    stats = await docker.get(
        f"/containers/{name}/stats", params={"stream": "false", "one-shot": "true"}
    )
    stats.raise_for_status()
    memory = stats.json().get("memory_stats") or {}
    usage = memory.get("usage")
    if usage is None:
        return row
    detail = memory.get("stats") or {}
    # docker stats 的口径：usage - inactive_file
    inactive_file = detail.get("inactive_file") or detail.get("total_inactive_file") or 0
    anon = detail.get("anon")  # cgroup v2；v1 没有 anon，用 rss 近似
    if anon is None:
        anon = detail.get("rss")
    row["rss_mb"] = round(max(0, usage - inactive_file) / MIB, 1)
    row["anon_mb"] = round(anon / MIB, 1) if anon is not None else None
    return row


async def oom_counts(docker: httpx.AsyncClient, names: list[str], since: int, seen: set) -> dict[str, int]:
    """返回每个容器在本次查询里“还没数过”的 OOM 事件数（来自 Docker 的 oom 事件），并记入 seen。

    Docker 守护进程的事件缓冲区是有限的（本机实测只留得住约 2 分钟，健康检查的 exec 事件会把旧事件冲掉），
    所以查询结果不能直接当累计数用：每拍只取增量，由调用方累加。
    RestartCount 只统计 restart 策略触发的重启：真实 OOMKill 会 +1，而 docker kill / chaos 强杀不会，
    所以 RestartCount 与 oom_count 一起看就能区分“被打爆”和“被强杀”。
    """
    filters = json.dumps({"container": names, "event": ["oom"]})
    response = await docker.get(
        "/events",
        params={"since": str(since), "until": str(int(time.time())), "filters": filters},
    )
    response.raise_for_status()
    fresh = dict.fromkeys(names, 0)
    for line in response.text.splitlines():
        if not line.strip():
            continue
        event = json.loads(line)
        name = event.get("Actor", {}).get("Attributes", {}).get("name")
        if name in fresh and event.get("Action") == "oom":
            key = (name, event.get("timeNano") or event.get("time"))
            if key not in seen:
                seen.add(key)
                fresh[name] += 1
    return fresh


async def redis_sample(
    events: aioredis.Redis, docket: aioredis.Redis, stream: str, previous: dict | None, dt: float
) -> dict[str, object]:
    """Redis 侧快照：内存 / 连接 / QPS，事件流的水位与消费者组，以及两个库的键数。"""
    info = await events.info()
    row: dict[str, object] = {
        "redis_used_mem_mb": round(int(info["used_memory"]) / MIB, 1),
        "redis_maxmemory_mb": round(int(info["maxmemory"]) / MIB, 1) if int(info.get("maxmemory", 0)) else None,
        "redis_connected_clients": int(info["connected_clients"]),
    }
    commands = int(info.get("total_commands_processed", 0))
    last_commands = previous.get("commands") if previous else None
    row["redis_ops_per_s"] = (
        round((commands - last_commands) / dt, 1) if last_commands is not None and dt > 0 else None
    )
    row["commands"] = commands

    try:
        row["redis_events_xlen"] = await events.xlen(stream)
        groups = await events.xinfo_groups(stream)
    except ResponseError:
        # 流还不存在（实验组 Server 尚未写入任何事件）
        row["redis_events_xlen"] = 0
        groups = []
    row["redis_events_groups_total"] = len(groups)
    row["redis_ephemeral_groups"] = sum(1 for group in groups if group["name"].startswith("ephemeral-"))
    row["redis_events_consumers"] = sum(int(group.get("consumers", 0)) for group in groups)
    row["redis_events_pending"] = sum(int(group.get("pending", 0)) for group in groups)
    row["redis_db0_keys"] = await events.dbsize()
    row["redis_docket_keys"] = await docket.dbsize()
    return row


def fmt(value: object, suffix: str = "") -> str:
    """数值带千分位；整数不带小数点（计数列不会显示成 5.0），缺失值为 -。"""
    if value is None or value == "":
        return "-"
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        if math.isnan(value):
            return "-"
        digits = 0 if float(value).is_integer() else 1
        return f"{value:,.{digits}f}{suffix}"
    return f"{value}{suffix}"


def format_row(row: dict[str, object], containers: list[str]) -> str:
    parts = []
    for name in containers:
        column = name.replace("-", "_")
        parts.append(
            f"{name} {fmt(row[f'{column}_rss_mb'], 'MB')} (anon {fmt(row[f'{column}_anon_mb'])})"
            f" restarts={row[f'{column}_restart_count']} oom={row[f'{column}_oom_count']}"
        )
    parts.append(
        f"redis used={fmt(row['redis_used_mem_mb'], 'MB')} clients={fmt(row['redis_connected_clients'])}"
        f" ops/s={fmt(row['redis_ops_per_s'])} xlen={fmt(row['redis_events_xlen'])}"
        f" groups={fmt(row['redis_events_groups_total'])} ephemeral={fmt(row['redis_ephemeral_groups'])}"
        f" pending={fmt(row['redis_events_pending'])} db0={fmt(row['redis_db0_keys'])} docket={fmt(row['redis_docket_keys'])}"
    )
    return " | ".join(parts)


async def wait_or_stop(stop: asyncio.Event, seconds: float) -> None:
    try:
        await asyncio.wait_for(stop.wait(), timeout=seconds)
    except TimeoutError:
        pass


async def sample_once(
    docker: httpx.AsyncClient,
    redis: tuple[aioredis.Redis, aioredis.Redis],
    args: argparse.Namespace,
    since: int,
    previous: dict | None,
    dt: float,
    state: dict,
) -> tuple[dict[str, object], dict | None]:
    """返回 (本拍的数据行, 下一拍计算 QPS 用的上一拍 Redis 读数)。state 里是跨拍累计的 OOM 计数。"""
    row: dict[str, object] = {}
    try:
        for name, fresh in (await oom_counts(docker, args.containers, since, state["oom_seen"])).items():
            state["oom_total"][name] += fresh
    except (httpx.HTTPError, ValueError):
        pass  # Docker 事件暂时查不到：这一拍的 OOM 计数沿用累计值
    for name in args.containers:
        column = name.replace("-", "_")
        try:
            sample = await container_sample(docker, name)
        except httpx.HTTPStatusError as exc:
            if exc.response.status_code == 404:
                sys.exit(f"容器 {name} 不存在，请检查 --containers 或先执行 make up")
            raise
        row[f"{column}_rss_mb"] = sample["rss_mb"]
        row[f"{column}_anon_mb"] = sample["anon_mb"]
        row[f"{column}_restart_count"] = sample["restart_count"]
        row[f"{column}_oom_count"] = state["oom_total"][name]
        row[f"{column}_limit_mb"] = sample["limit_mb"]

    events_redis, docket_redis = redis
    try:
        row.update(await redis_sample(events_redis, docket_redis, args.stream, previous, dt))
    except RedisError as exc:
        # Redis 暂时不可达（或还没启动）：这一拍的 Redis 列留空，下一拍再试
        print(f"[collector] Redis 采样失败，跳过本拍: {exc!r}", file=sys.stderr, flush=True)
        return row, None
    return row, row


def print_summary(rows: list[dict[str, object]], containers: list[str]) -> None:
    def values(key: str) -> list[float]:
        return [float(row[key]) for row in rows if row.get(key) not in (None, "")]

    print(f"\n==== collector 汇总（{len(rows)} 个采样点）====")
    for name in containers:
        column = name.replace("-", "_")
        rss = values(f"{column}_rss_mb")
        restarts = rows[-1].get(f"{column}_restart_count") if rows else None
        ooms = values(f"{column}_oom_count")
        limit = next((row[f"{column}_limit_mb"] for row in rows if row.get(f"{column}_limit_mb")), None)
        print(
            f"  {name}: RSS 峰值 {fmt(max(rss) if rss else None, 'MB')}，"
            f"末值 {fmt(rss[-1] if rss else None, 'MB')}，上限 {fmt(limit, 'MB')}，"
            f"重启 {restarts} 次，OOM {fmt(max(ooms) if ooms else None)} 次"
        )
    for key, label in (
        ("redis_used_mem_mb", "Redis used_memory 峰值"),
        ("redis_events_xlen", "events 流 XLEN 峰值"),
        ("redis_ephemeral_groups", "ephemeral-* 消费者组峰值"),
        ("redis_events_pending", "events 流 pending 条目峰值"),
        ("redis_connected_clients", "Redis 客户端连接数峰值"),
    ):
        series = values(key)
        tail = series[-1] if series else None
        print(f"  {label}: {fmt(max(series) if series else None)}，末值 {fmt(tail)}")


async def main(stop: asyncio.Event) -> int:
    args = parse_args()
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)

    columns = ["ts", "elapsed_s"]
    for name in args.containers:
        column = name.replace("-", "_")
        columns += [f"{column}_rss_mb", f"{column}_anon_mb", f"{column}_restart_count", f"{column}_oom_count", f"{column}_limit_mb"]
    columns += [
        "redis_used_mem_mb", "redis_maxmemory_mb", "redis_connected_clients", "redis_ops_per_s",
        "redis_events_xlen", "redis_events_groups_total", "redis_ephemeral_groups", "redis_events_consumers",
        "redis_events_pending", "redis_db0_keys", "redis_docket_keys",
    ]

    events_redis = aioredis.Redis.from_url(args.redis_url, decode_responses=True)
    docket_redis = aioredis.Redis.from_url(args.docket_url, decode_responses=True)
    rows: list[dict[str, object]] = []
    previous: dict | None = None
    since = int(time.time())
    state: dict = {"oom_seen": set(), "oom_total": dict.fromkeys(args.containers, 0)}

    async with docker_client(args.docker_socket) as docker:
        handle = out.open("w", newline="", encoding="utf-8")
        writer = csv.DictWriter(handle, fieldnames=columns, restval="")
        writer.writeheader()
        print(
            f"collector: 每 {args.interval:g}s 采样一次 -> {out}\n"
            f"  容器: {', '.join(args.containers)}\n"
            f"  事件总线: {args.redis_url}（流 {args.stream!r}）  Docket: {args.docket_url}",
            flush=True,
        )
        started = time.perf_counter()
        last_perf = started
        next_at = started
        while True:
            now = time.perf_counter()
            dt = now - last_perf
            last_perf = now

            row, previous = await sample_once(docker, (events_redis, docket_redis), args, since, previous, dt, state)
            row = {"ts": utcnow_iso(), "elapsed_s": round(now - started, 1), **row}
            rows.append(row)
            writer.writerow({key: row.get(key, "") for key in columns})
            handle.flush()
            if not args.quiet:
                print(f"[+{row['elapsed_s']:>7.1f}s] {format_row(row, args.containers)}", flush=True)

            if stop.is_set() or (args.duration is not None and now - started >= args.duration):
                break
            next_at += args.interval
            await wait_or_stop(stop, next_at - time.perf_counter())
            if next_at < time.perf_counter():
                next_at = time.perf_counter()

        handle.close()

    await asyncio.gather(events_redis.aclose(), docket_redis.aclose())
    print_summary(rows, args.containers)
    print(f"CSV: {out}")
    return 0


def run_async(main_coro) -> int:
    async def runner() -> int:
        stop = asyncio.Event()
        loop = asyncio.get_running_loop()

        def request_stop(signame: int) -> None:
            if stop.is_set():
                for sig in (signal.SIGINT, signal.SIGTERM):
                    loop.remove_signal_handler(sig)
                    signal.signal(sig, signal.SIG_DFL)
                signal.raise_signal(signame)
                return
            stop.set()

        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, request_stop, sig)
        return await main_coro(stop)

    return asyncio.run(runner())


if __name__ == "__main__":
    try:
        sys.exit(run_async(main))
    except httpx.ConnectError as exc:
        sys.exit(f"连不上 Docker Engine（{exc}）。请确认 Docker 已启动，且当前用户可以访问 docker socket。")
