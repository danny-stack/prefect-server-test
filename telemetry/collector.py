"""容器 RSS / CPU + Redis 内部指标采样器：每 --interval 秒写一行 metrics.csv。

容器层走 Docker Engine API（unix socket），取的是与 `docker stats` 相同口径的工作集
（usage - inactive_file），同时记录匿名内存（anon）、CPU 占用、重启次数和 OOM 次数；Redis 层用
redis-py 直连。不依赖 Prometheus / Grafana / cAdvisor。

列名约定：容器 server-mem -> server_mem_*（容器名里的 - 换成 _）。
Redis 指标默认是不带前缀的 redis_* 列（--redis-url 指的那个实例）；用 --extra-redis 再带上别的
Redis 实例时（每个 Redis 实验组一个），它们的列带容器名前缀，例如 server_redis_3629_redis_used_mem_mb。
栈里没有 Redis（探针、单 Server 对比）时用 --no-redis。

用法：
    python telemetry/collector.py                       # 5s 间隔，Ctrl+C 停止
    python telemetry/collector.py --duration 45m        # 到时自动退出
    python telemetry/collector.py --no-redis --containers server-mem,postgres
    python telemetry/collector.py --extra-redis server-redis-396=redis://:pwd@127.0.0.1:6382/0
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
from dataclasses import dataclass, field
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
REDIS_SUMMARY = (
    ("redis_used_mem_mb", "Redis used_memory 峰值"),
    ("redis_events_xlen", "events 流 XLEN 峰值"),
    ("redis_ephemeral_groups", "ephemeral-* 消费者组峰值"),
    ("redis_events_pending", "events 流 pending 条目峰值"),
    ("redis_connected_clients", "Redis 客户端连接数峰值"),
)
REDIS_COLUMNS = (
    "redis_used_mem_mb", "redis_maxmemory_mb", "redis_connected_clients", "redis_ops_per_s",
    "redis_events_xlen", "redis_events_groups_total", "redis_ephemeral_groups", "redis_events_consumers",
    "redis_events_pending", "redis_db0_keys", "redis_docket_keys",
)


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


@dataclass
class RedisTarget:
    """一个要采样的 Redis 实例：label 是列名前缀，主实例为空串，其余形如 server_redis_3629_。"""

    label: str
    events: aioredis.Redis
    docket: aioredis.Redis
    previous: dict | None = field(default=None, repr=False)

    @property
    def name(self) -> str:
        return self.label.rstrip("_").replace("_", "-") or "redis"


def docket_url_of(url: str) -> str:
    """同一个 Redis 的 DB 1。"""
    return urlunsplit(urlsplit(url)._replace(path="/1"))


def parse_extra(spec: str) -> tuple[str, str]:
    name, sep, url = spec.partition("=")
    if not sep or not name.strip() or not url.strip():
        raise argparse.ArgumentTypeError(f"无法解析 --extra-redis 的 {spec!r}，应为 容器名=redis://...")
    return name.strip(), url.strip()


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="采样 Server 容器与 Redis 内部指标，写入 CSV。")
    parser.add_argument("--interval", type=float, default=5.0, help="采样间隔，秒（默认 5）")
    parser.add_argument("--duration", type=parse_duration, default=None, help="采样时长，如 90s / 45m；不指定则一直采样到 Ctrl+C")
    parser.add_argument("--out", default=DEFAULT_OUT, help=f"输出 CSV 路径（默认 {DEFAULT_OUT}）")
    parser.add_argument("--containers", default=DEFAULT_CONTAINERS, help=f"要采样的容器名，逗号分隔（默认 {DEFAULT_CONTAINERS}）")
    parser.add_argument("--docker-socket", default="/var/run/docker.sock", help="Docker unix socket 路径")
    parser.add_argument("--redis-url", default=DEFAULT_REDIS_URL, help="主 Redis 实例 DB 0（事件总线）的连接 URL")
    parser.add_argument("--docket-url", default=None, help="主 Redis 实例 DB 1（Docket）的连接 URL；默认把 --redis-url 的库号换成 1")
    parser.add_argument(
        "--extra-redis",
        action="append",
        default=[],
        type=parse_extra,
        metavar="容器名=URL",
        help="再多采一个 Redis 实例（DB 0），可重复；列名带容器名前缀，Docket 固定取它的 DB 1",
    )
    parser.add_argument("--stream", default="events", help="要盯水位的事件流键名（默认 events）")
    parser.add_argument("--no-redis", action="store_true", help="栈里没有 Redis：不采样 Redis，CSV 里也不出现 redis_* 列")
    parser.add_argument("--quiet", action="store_true", help="不打印每个采样点的摘要行")
    args = parser.parse_args(argv)
    if args.interval <= 0:
        parser.error("--interval 必须是正数")
    if args.duration is not None and args.duration <= 0:
        parser.error("--duration 必须是正数")
    args.containers = [name.strip() for name in args.containers.split(",") if name.strip()]
    if not args.containers:
        parser.error("--containers 不能为空")
    if args.no_redis and args.extra_redis:
        parser.error("--no-redis 与 --extra-redis 不能同时用")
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


def cpu_percent(stats: dict, name: str, previous_cpu: dict) -> float | None:
    """与 docker stats 同口径的 CPU 占用（100% = 占满一个核），由本拍与上一拍的累计值相除得到。

    one-shot 采样不带“上一拍”，所以 Docker 自己算不出 CPU%，这里用 collector 相邻两拍
    （间隔 --interval 秒）的差值来算；第一拍没有上一拍，留空。
    """
    cpu = ((stats.get("cpu_stats") or {}).get("cpu_usage") or {}).get("total_usage")
    system = (stats.get("cpu_stats") or {}).get("system_cpu_usage")
    if not cpu or not system:
        return None
    used, total = previous_cpu.get(name, (None, None))
    previous_cpu[name] = (cpu, system)
    if used is None or cpu <= used or system <= total:  # 首拍，或容器刚重启、计数归零
        return None
    cpu_stats = stats.get("cpu_stats") or {}
    per_cpu = (cpu_stats.get("cpu_usage") or {}).get("percpu_usage") or []
    online = cpu_stats.get("online_cpus") or len(per_cpu) or 1
    return round((cpu - used) / (system - total) * online * 100, 1)


async def container_sample(
    docker: httpx.AsyncClient, name: str, previous_cpu: dict
) -> dict[str, object]:
    """一个容器的内存 / CPU / 重启 / OOM 快照；容器没在运行时内存各列留空。"""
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
        "cpu_pct": None,
    }

    if not info["State"]["Running"]:
        return row  # 已停止的容器：cgroup 里可能还留着退出前的读数，不能当成当前值

    stats = await docker.get(
        f"/containers/{name}/stats", params={"stream": "false", "one-shot": "true"}
    )
    stats.raise_for_status()
    raw = stats.json()
    row["cpu_pct"] = cpu_percent(raw, name, previous_cpu)
    memory = raw.get("memory_stats") or {}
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


async def redis_sample(target: RedisTarget, stream: str, dt: float) -> dict[str, object]:
    """Redis 侧快照：内存 / 连接 / QPS，事件流的水位与消费者组，以及两个库的键数（列名不带前缀）。"""
    info = await target.events.info()
    row: dict[str, object] = {
        "redis_used_mem_mb": round(int(info["used_memory"]) / MIB, 1),
        "redis_maxmemory_mb": round(int(info["maxmemory"]) / MIB, 1) if int(info.get("maxmemory", 0)) else None,
        "redis_connected_clients": int(info["connected_clients"]),
    }
    commands = int(info.get("total_commands_processed", 0))
    last_commands = target.previous.get("commands") if target.previous else None
    row["redis_ops_per_s"] = (
        round((commands - last_commands) / dt, 1) if last_commands is not None and dt > 0 else None
    )
    row["commands"] = commands

    try:
        row["redis_events_xlen"] = await target.events.xlen(stream)
        groups = await target.events.xinfo_groups(stream)
    except ResponseError:
        # 流还不存在（Server 尚未写入任何事件）
        row["redis_events_xlen"] = 0
        groups = []
    row["redis_events_groups_total"] = len(groups)
    row["redis_ephemeral_groups"] = sum(1 for group in groups if group["name"].startswith("ephemeral-"))
    row["redis_events_consumers"] = sum(int(group.get("consumers", 0)) for group in groups)
    row["redis_events_pending"] = sum(int(group.get("pending", 0)) for group in groups)
    row["redis_db0_keys"] = await target.events.dbsize()
    row["redis_docket_keys"] = await target.docket.dbsize()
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


def format_row(row: dict[str, object], containers: list[str], redis_targets: list[RedisTarget]) -> str:
    parts = []
    for name in containers:
        column = name.replace("-", "_")
        parts.append(
            f"{name} {fmt(row[f'{column}_rss_mb'], 'MB')} (anon {fmt(row[f'{column}_anon_mb'])})"
            f" cpu={fmt(row[f'{column}_cpu_pct'], '%')} restarts={row[f'{column}_restart_count']} oom={row[f'{column}_oom_count']}"
        )
    for target in redis_targets:
        if f"{target.label}redis_used_mem_mb" not in row:
            parts.append(f"{target.name}: Redis 不可达")
            continue
        prefix = target.label
        parts.append(
            f"{target.name} used={fmt(row[f'{prefix}redis_used_mem_mb'], 'MB')} clients={fmt(row[f'{prefix}redis_connected_clients'])}"
            f" ops/s={fmt(row[f'{prefix}redis_ops_per_s'])} xlen={fmt(row[f'{prefix}redis_events_xlen'])}"
            f" groups={fmt(row[f'{prefix}redis_events_groups_total'])} ephemeral={fmt(row[f'{prefix}redis_ephemeral_groups'])}"
            f" pending={fmt(row[f'{prefix}redis_events_pending'])} db0={fmt(row[f'{prefix}redis_db0_keys'])} docket={fmt(row[f'{prefix}redis_docket_keys'])}"
        )
    return " | ".join(parts)


async def wait_or_stop(stop: asyncio.Event, seconds: float) -> None:
    try:
        await asyncio.wait_for(stop.wait(), timeout=seconds)
    except TimeoutError:
        pass


async def sample_once(
    docker: httpx.AsyncClient,
    redis_targets: list[RedisTarget],
    args: argparse.Namespace,
    since: int,
    dt: float,
    state: dict,
) -> dict[str, object]:
    """采一拍。state 里是跨拍累计的 OOM 计数和上一拍的 CPU 读数。"""
    row: dict[str, object] = {}
    try:
        for name, fresh in (await oom_counts(docker, args.containers, since, state["oom_seen"])).items():
            state["oom_total"][name] += fresh
    except (httpx.HTTPError, ValueError):
        pass  # Docker 事件暂时查不到：这一拍的 OOM 计数沿用累计值
    for name in args.containers:
        column = name.replace("-", "_")
        try:
            sample = await container_sample(docker, name, state["cpu_prev"])
        except httpx.HTTPStatusError as exc:
            if exc.response.status_code == 404:
                sys.exit(f"容器 {name} 不存在，请检查 --containers 或先执行 make up")
            raise
        row[f"{column}_rss_mb"] = sample["rss_mb"]
        row[f"{column}_anon_mb"] = sample["anon_mb"]
        row[f"{column}_restart_count"] = sample["restart_count"]
        row[f"{column}_oom_count"] = state["oom_total"][name]
        row[f"{column}_limit_mb"] = sample["limit_mb"]
        row[f"{column}_cpu_pct"] = sample["cpu_pct"]

    for target in redis_targets:
        try:
            sample = await redis_sample(target, args.stream, dt)
        except RedisError as exc:
            # Redis 暂时不可达（断连演练、还没启动、写满后的拒写）：这个实例的本拍留空，下一拍再试
            print(f"[collector] Redis 采样失败，跳过本拍（{target.name}）: {exc!r}", file=sys.stderr, flush=True)
            target.previous = None
            continue
        target.previous = sample
        row.update({f"{target.label}{key}": value for key, value in sample.items()})
    return row


def print_summary(rows: list[dict[str, object]], containers: list[str], redis_targets: list[RedisTarget]) -> None:
    def values(key: str) -> list[float]:
        return [float(row[key]) for row in rows if row.get(key) not in (None, "")]

    print(f"\n==== collector 汇总（{len(rows)} 个采样点）====")
    for name in containers:
        column = name.replace("-", "_")
        rss = values(f"{column}_rss_mb")
        cpu = values(f"{column}_cpu_pct")
        restarts = rows[-1].get(f"{column}_restart_count")
        ooms = values(f"{column}_oom_count")
        limit = next((row[f"{column}_limit_mb"] for row in rows if row.get(f"{column}_limit_mb")), None)
        print(
            f"  {name}: RSS 峰值 {fmt(max(rss) if rss else None, 'MB')}，"
            f"末值 {fmt(rss[-1] if rss else None, 'MB')}，上限 {fmt(limit, 'MB')}，"
            f"CPU 峰值 {fmt(max(cpu) if cpu else None, '%')}，"
            f"重启 {restarts} 次，OOM {fmt(max(ooms) if ooms else None)} 次"
        )
    for target in redis_targets:
        prefix = target.label
        print(f"  {target.name}:")
        for key, label in REDIS_SUMMARY:
            series = values(f"{prefix}{key}")
            tail = series[-1] if series else None
            print(f"    {label}: {fmt(max(series) if series else None)}，末值 {fmt(tail)}")


async def main(stop: asyncio.Event) -> int:
    args = parse_args()
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)

    columns = ["ts", "elapsed_s"]
    for name in args.containers:
        column = name.replace("-", "_")
        columns += [f"{column}_rss_mb", f"{column}_anon_mb", f"{column}_cpu_pct", f"{column}_restart_count", f"{column}_oom_count", f"{column}_limit_mb"]

    redis_targets: list[RedisTarget] = []
    if not args.no_redis:
        docket_url = args.docket_url or docket_url_of(args.redis_url)
        redis_targets.append(
            RedisTarget("", aioredis.Redis.from_url(args.redis_url, decode_responses=True), aioredis.Redis.from_url(docket_url, decode_responses=True))
        )
        for name, url in args.extra_redis:
            redis_targets.append(
                RedisTarget(
                    f"{name.replace('-', '_')}_",
                    aioredis.Redis.from_url(url, decode_responses=True),
                    aioredis.Redis.from_url(docket_url_of(url), decode_responses=True),
                )
            )
    for target in redis_targets:
        columns += [f"{target.label}{column}" for column in REDIS_COLUMNS]

    rows: list[dict[str, object]] = []
    since = int(time.time())
    state: dict = {"oom_seen": set(), "oom_total": dict.fromkeys(args.containers, 0), "cpu_prev": {}}

    async with docker_client(args.docker_socket) as docker:
        handle = out.open("w", newline="", encoding="utf-8")
        writer = csv.DictWriter(handle, fieldnames=columns, restval="")
        writer.writeheader()
        print(
            f"collector: 每 {args.interval:g}s 采样一次 -> {out}\n"
            f"  容器: {', '.join(args.containers)}\n"
            + (
                "  Redis: 不采样（--no-redis）"
                if not redis_targets
                else "  Redis: " + ", ".join(f"{target.name}（流 {args.stream!r}，Docket 在 DB 1）" for target in redis_targets)
            ),
            flush=True,
        )
        started = time.perf_counter()
        last_perf = started
        next_at = started
        while True:
            now = time.perf_counter()
            dt = now - last_perf
            last_perf = now

            row = await sample_once(docker, redis_targets, args, since, dt, state)
            row = {"ts": utcnow_iso(), "elapsed_s": round(now - started, 1), **row}
            rows.append(row)
            writer.writerow({key: row.get(key, "") for key in columns})
            handle.flush()
            if not args.quiet:
                print(f"[+{row['elapsed_s']:>7.1f}s] {format_row(row, args.containers, redis_targets)}", flush=True)

            if stop.is_set() or (args.duration is not None and now - started >= args.duration):
                break
            next_at += args.interval
            await wait_or_stop(stop, next_at - time.perf_counter())
            if next_at < time.perf_counter():
                next_at = time.perf_counter()

        handle.close()

    await asyncio.gather(*(client.aclose() for target in redis_targets for client in (target.events, target.docket)))
    print_summary(rows, args.containers, redis_targets)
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
