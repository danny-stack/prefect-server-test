"""场景 1：高频事件注入 + WebSocket 订阅者闪断（压 Messaging Broker & Cache）。

同一个生产者按固定速率生成事件批次，并把**逐字节相同**的批次同时投递给 --servers 里的
每个 Server（默认对照组 mem + 实验组 redis），保证两侧收到完全相同的流量：

  * POST /api/events        每批 --batch-size 条事件，单条带 --payload-kb KB 随机 payload 和唯一 id
  * /api/events/out         --ws-clients 个协程反复“订阅 -> 保持 --ws-hold 秒 -> 断开”

每 --stats-every 秒把各 Server 的吞吐 / 延迟 / 错误 / WS 收包数写进 CSV。

用法：
    python loadgen/event_storm.py                          # 默认 200 ev/s，持续 20 分钟
    python loadgen/event_storm.py --rate 300 --duration 15m --payload-kb 4
    python loadgen/event_storm.py --servers mem=http://127.0.0.1:4200   # 只压单个 Server
"""
from __future__ import annotations

import argparse
import asyncio
import json
import random
import sys
import time
import uuid
from collections import Counter
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path

import _common
import httpx
import websockets

# 握手与服务端流式输出协议见 prefect/server/api/events.py 与 utilities/subscriptions.py：
# 必须带子协议 "prefect"，先发 {"type": "auth"}，收到 auth_success 后再发 filter 消息；
# filter 里的 occurred 窗口必须显式给（见 build_filter_message），否则收不到实时事件。
WS_FILTER_STORM = '{"event": {"prefix": ["lab.storm"]}}'
EVENT_KINDS = ("tick", "data", "sync", "warn", "gc")


@dataclass
class HttpStats:
    """一个 Server 上 POST /api/events 的计数。interval_* 是“本间隔”的增量。"""

    events_per_batch: int
    interval_ok: int = 0
    interval_err: int = 0
    interval_skipped: int = 0
    interval_latencies: list[float] = field(default_factory=list)
    inflight: int = 0
    total_ok: int = 0
    total_err: int = 0
    total_events: int = 0
    total_skipped: int = 0
    all_latencies: list[float] = field(default_factory=list)
    errors: Counter[str] = field(default_factory=Counter)

    def take_interval(self, dt: float) -> dict[str, float | int | None]:
        eps = self.interval_ok * self.events_per_batch / dt if dt > 0 else 0.0
        row = {
            "eps": round(eps, 1),
            "ok": self.interval_ok,
            "err": self.interval_err,
            "skipped": self.interval_skipped,
            "inflight": self.inflight,
            "p50_ms": _common.round_or_none(_common.percentile(self.interval_latencies, 50)),
            "p95_ms": _common.round_or_none(_common.percentile(self.interval_latencies, 95)),
            "max_ms": _common.round_or_none(max(self.interval_latencies, default=None)),
            "events_total": self.total_events,
        }
        self.interval_ok = self.interval_err = self.interval_skipped = 0
        self.interval_latencies = []
        return row


@dataclass
class WsStats:
    """一个 Server 上 WebSocket 闪断的计数。"""

    interval_open: int = 0
    interval_rx: int = 0
    interval_err: int = 0
    total_open: int = 0
    total_rx: int = 0
    total_err: int = 0
    errors: Counter[str] = field(default_factory=Counter)

    def take_interval(self, dt: float) -> dict[str, float | int]:
        row = {
            "ws_open": self.interval_open,
            "ws_rx": self.interval_rx,
            "ws_rxps": round(self.interval_rx / dt, 1) if dt > 0 else 0.0,
            "ws_err": self.interval_err,
        }
        self.interval_open = self.interval_rx = self.interval_err = 0
        return row


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="场景 1：高频事件注入 + WebSocket 订阅者闪断，对称压测多个 Prefect Server。"
    )
    parser.add_argument("--rate", type=_common.positive_float, default=200.0, help="每个 Server 的目标事件速率，events/s（默认 200，建议 150～300）")
    parser.add_argument("--batch-size", type=_common.positive_int, default=50, help="每批 POST 的事件条数（默认 50）")
    parser.add_argument("--payload-kb", type=_common.positive_float, default=3.5, help="单条事件 payload 的大小，KB（默认 3.5）")
    parser.add_argument("--duration", type=_common.parse_duration, default="20m", help="持续时间，如 90s / 20m / 1h（默认 20m）")
    parser.add_argument("--follows-ratio", type=float, default=0.2, help="多少比例的事件带 follows 字段（触发因果排序逻辑），0～1，默认 0.2")
    parser.add_argument("--event-prefix", default="lab.storm", help="事件名前缀（默认 lab.storm）")
    parser.add_argument("--seed", type=int, default=None, help="payload 随机种子（默认取自系统随机源；事件 id 每次运行都唯一，不受种子影响）")
    parser.add_argument("--concurrency", type=_common.positive_int, default=16, help="每个 Server 的并发发送协程数（默认 16）")
    parser.add_argument("--queue-size", type=_common.positive_int, default=200, help="每个 Server 的待发送批次队列上限，满了就丢弃并计入 skipped（默认 200）")
    parser.add_argument("--timeout", type=_common.positive_float, default=10.0, help="单个 HTTP 请求超时，秒（默认 10）")
    parser.add_argument("--ws-clients", type=int, default=5, help="每个 Server 上反复建断的 WebSocket 协程数，0 表示关闭（默认 5）")
    parser.add_argument("--ws-hold", type=_common.positive_float, default=3.0, help="每次订阅保持的时长，秒，带 ±20%% 抖动（默认 3）")
    parser.add_argument("--ws-pause", type=_common.positive_float, default=0.5, help="断开后到下一次重连的间隔，秒，带 0.5～1.5 倍抖动（默认 0.5）")
    parser.add_argument("--ws-abrupt-ratio", type=float, default=0.5, help="多少比例的断开走“不发 close 帧直接断 TCP”的闪断路径，0～1（默认 0.5）")
    parser.add_argument(
        "--ws-filter",
        default=WS_FILTER_STORM,
        help="WebSocket 订阅的 EventFilter JSON（默认只订阅本脚本注入的事件；occurred 窗口自动补成"
        "“最近 1 分钟 ～ 365 天后”，与官方客户端一致）",
    )
    _common.add_common_arguments(parser)
    parser.set_defaults(out="data/current/event_storm.csv")
    args = parser.parse_args(argv)
    if not 0.0 <= args.follows_ratio <= 1.0:
        parser.error("--follows-ratio 必须在 0～1 之间")
    if not 0.0 <= args.ws_abrupt_ratio <= 1.0:
        parser.error("--ws-abrupt-ratio 必须在 0～1 之间")
    if args.ws_clients < 0:
        parser.error("--ws-clients 不能为负")
    try:
        filter_value = json.loads(args.ws_filter)
    except json.JSONDecodeError as exc:
        parser.error(f"--ws-filter 不是合法 JSON: {exc}")
    if not isinstance(filter_value, dict):
        parser.error("--ws-filter 必须是一个 JSON 对象")
    if not isinstance(filter_value.get("occurred", {}), dict):
        parser.error("--ws-filter 里的 occurred 必须是一个 JSON 对象")
    return args


def random_hex(rng: random.Random, n_chars: int) -> str:
    return f"{rng.getrandbits(4 * n_chars):0{n_chars}x}"


class BatchFactory:
    """按 seq 确定性地生成事件批次；payload 由种子决定，事件 id 由“运行随机数 + seq”决定。"""

    def __init__(self, args: argparse.Namespace, seed: int) -> None:
        self.args = args
        self.rng = random.Random(seed)
        self.blob_chars = max(16, int(args.payload_kb * 1024) - 48)
        # 每次运行一个随机 nonce：即使复用同一个 --seed，事件 id 也不会跨运行重复。
        # 这一点很关键——实验组的 Redis 去重缓存按 id 记 5 分钟，重复 id 会被静默吞掉，破坏 A/B 对称。
        self.run_nonce = random.SystemRandom().getrandbits(64)

    def event_id(self, seq: int) -> str:
        value = (self.run_nonce << 64) | (seq & 0xFFFFFFFFFFFFFFFF)
        return str(uuid.UUID(int=value, version=4))

    def make_batch(self, seq: int) -> bytes:
        args = self.args
        kinds = [f"{args.event_prefix}.{kind}" for kind in EVENT_KINDS]
        occurred = _common.utcnow_iso()
        events = []
        for offset in range(args.batch_size):
            index = seq + offset
            follows = None
            if offset > 0 and self.rng.random() < args.follows_ratio:
                follows = self.event_id(index - 1)
            events.append(
                {
                    "occurred": occurred,
                    "event": kinds[index % len(kinds)],
                    "resource": {
                        "prefect.resource.id": f"lab.storm.node.{index % 200:03d}",
                        "prefect.resource.name": f"node-{index % 200:03d}",
                    },
                    "related": [
                        {
                            "prefect.resource.id": f"lab.storm.tenant.{index % 8}",
                            "prefect.resource.role": "tenant",
                        }
                    ],
                    "payload": {
                        "seq": index,
                        "kind": kinds[index % len(kinds)],
                        "blob": random_hex(self.rng, self.blob_chars),
                    },
                    "id": self.event_id(index),
                    **({"follows": follows} if follows else {}),
                }
            )
        return json.dumps(events, separators=(",", ":")).encode()


async def produce(
    stop: asyncio.Event,
    factory: BatchFactory,
    queues: dict[str, asyncio.Queue[bytes]],
    stats: dict[str, HttpStats],
    args: argparse.Namespace,
) -> None:
    """开环定速生产：按固定节拍生成批次并分发给每个 Server 的队列，从不因某个 Server 变慢而等待。"""
    loop = asyncio.get_running_loop()
    batch_interval = args.batch_size / args.rate
    next_at = loop.time()
    seq = 0
    while not stop.is_set():
        body = factory.make_batch(seq)
        for label, queue in queues.items():
            try:
                queue.put_nowait(body)
            except asyncio.QueueFull:
                # 该 Server 已经积压到队列上限（多半是 OOM 重启中）：丢弃并计数，而不是拖慢另一侧
                stats[label].interval_skipped += 1
                stats[label].total_skipped += 1
        seq += args.batch_size
        next_at += batch_interval
        pause = next_at - loop.time()
        if pause > 0:
            await asyncio.sleep(pause)
        elif pause < -5.0:
            # 本机卡顿导致落后超过 5s：重新对齐节拍，避免追帧风暴
            next_at = loop.time()


async def send(
    stop: asyncio.Event,
    client: httpx.AsyncClient,
    queue: asyncio.Queue[bytes],
    st: HttpStats,
) -> None:
    while not stop.is_set():
        try:
            body = await asyncio.wait_for(queue.get(), timeout=0.5)
        except TimeoutError:
            continue
        st.inflight += 1
        started = time.perf_counter()
        try:
            response = await client.post(
                "/api/events", content=body, headers={"Content-Type": "application/json"}
            )
            latency_ms = (time.perf_counter() - started) * 1000
            st.interval_latencies.append(latency_ms)
            st.all_latencies.append(latency_ms)
            if response.status_code == 204:
                st.interval_ok += 1
                st.total_ok += 1
                st.total_events += st.events_per_batch
            else:
                st.interval_err += 1
                st.total_err += 1
                st.errors[f"http_{response.status_code}"] += 1
        except httpx.HTTPError as exc:
            st.interval_err += 1
            st.total_err += 1
            st.errors[_common.error_kind(exc)] += 1
        finally:
            st.inflight -= 1


def build_filter_message(args: argparse.Namespace) -> str:
    """按官方客户端 PrefectEventSubscriber（prefect/events/clients.py）的做法组装 filter 消息。

    必须显式给 occurred 窗口：3.6.8 里 EventOccurredFilter.until 的默认值是“校验过滤器的时刻”，
    不传的话订阅之后发生的实时事件会被全部过滤掉，订阅者只能捡到订阅瞬间还在管道里的几条
    （实测：长连接订阅者在 1000 条事件里收到 0 条）。用户自带的 occurred 字段优先。
    """
    user_filter = json.loads(args.ws_filter)
    now = datetime.now(UTC)
    occurred = {
        "since": (now - timedelta(minutes=1)).isoformat(),
        "until": (now + timedelta(days=365)).isoformat(),
        **(user_filter.get("occurred") or {}),
    }
    return json.dumps(
        {"type": "filter", "filter": {**user_filter, "occurred": occurred}, "backfill": False}
    )


async def ws_flap(
    stop: asyncio.Event,
    target: _common.Target,
    st: WsStats,
    args: argparse.Namespace,
    rng: random.Random,
) -> None:
    loop = asyncio.get_running_loop()
    url = f"{target.ws_base}/api/events/out"
    while not stop.is_set():
        filter_message = build_filter_message(args)  # 每次订阅都要重新取时间
        try:
            async with websockets.connect(
                url,
                subprotocols=["prefect"],
                open_timeout=5,
                close_timeout=1,
                compression=None,
                proxy=None,  # 直连本机容器，不读 http_proxy 等环境变量
            ) as ws:
                await ws.send(json.dumps({"type": "auth"}))
                reply = json.loads(await asyncio.wait_for(ws.recv(), timeout=5))
                if reply.get("type") != "auth_success":
                    raise RuntimeError(f"WebSocket auth 失败: {reply}")
                await ws.send(filter_message)
                st.interval_open += 1
                st.total_open += 1

                deadline = loop.time() + args.ws_hold * (0.8 + 0.4 * rng.random())
                while not stop.is_set():
                    remaining = deadline - loop.time()
                    if remaining <= 0:
                        break
                    try:
                        # 每 0.5s 醒一次看 stop，Ctrl+C 时不用等完整个保持时长
                        await asyncio.wait_for(ws.recv(), timeout=min(remaining, 0.5))
                    except TimeoutError:
                        if loop.time() < deadline:
                            continue
                        break
                    # 这条连接上握手之后只会收到 {"type": "event", ...}，直接计数即可
                    st.interval_rx += 1
                    st.total_rx += 1

                if rng.random() < args.ws_abrupt_ratio:
                    transport = getattr(ws, "transport", None)
                    if transport is not None:
                        # 不发 close 帧直接断开 TCP，模拟网络闪断
                        transport.abort()
        except (websockets.WebSocketException, OSError, TimeoutError, RuntimeError) as exc:
            st.interval_err += 1
            st.total_err += 1
            st.errors[type(exc).__name__] += 1
        await _common.wait_or_stop(stop, args.ws_pause * (0.5 + rng.random()))


def print_summary(
    targets: list[_common.Target],
    http: dict[str, HttpStats],
    ws: dict[str, WsStats],
    seconds: float,
    out: Path,
) -> None:
    print(f"\n==== event_storm 汇总（{_fmt_duration(seconds)}）====")
    rows = []
    for target in targets:
        st = http[target.label]
        p95 = _common.percentile(st.all_latencies, 95)
        rows.append(
            [
                target.label,
                f"{st.total_events:,}",
                f"{st.total_err:,}",
                f"{st.total_skipped:,}",
                f"{st.total_events / seconds if seconds else 0:,.1f}",
                f"{p95:,.1f} ms" if p95 is not None else "-",
            ]
        )
    print(
        _common.render_table(
            ["目标", "成功事件", "失败批次", "跳过批次", "平均 ev/s", "整体 p95"],
            rows,
            [12, 12, 10, 10, 12, 12],
        )
    )
    for target in targets:
        st = http[target.label]
        if st.errors:
            detail = ", ".join(f"{kind}={count}" for kind, count in st.errors.most_common())
            print(f"{target.label} HTTP 错误明细: {detail}")
    if any(ws[t.label].total_open or ws[t.label].total_err for t in targets):
        print("WebSocket 闪断:")
        for target in targets:
            st = ws[target.label]
            detail = ", ".join(f"{kind}={count}" for kind, count in st.errors.most_common())
            print(
                f"  {target.label}: 建连 {st.total_open:,} 次，收到事件 {st.total_rx:,} 条，"
                f"失败 {st.total_err:,} 次" + (f"（{detail}）" if detail else "")
            )
    print(f"CSV: {out}")


def _fmt_duration(seconds: float) -> str:
    if seconds < 120:
        return f"{seconds:.0f} 秒"
    return f"{seconds / 60:.1f} 分钟"


async def main(stop: asyncio.Event) -> int:
    args = parse_args()
    out = Path(args.out)
    targets = _common.parse_servers(args.servers)
    seed = args.seed if args.seed is not None else random.SystemRandom().getrandbits(32)
    factory = BatchFactory(args, seed)

    http = {t.label: HttpStats(events_per_batch=args.batch_size) for t in targets}
    ws = {t.label: WsStats() for t in targets}
    queues = {t.label: asyncio.Queue(maxsize=args.queue_size) for t in targets}

    columns = ["eps", "ok", "err", "skipped", "inflight", "p50_ms", "p95_ms", "max_ms", "events_total", "ws_open", "ws_rx", "ws_rxps", "ws_err"]
    fieldnames = ["ts", "elapsed_s"] + [f"{t.label}_{c}" for t in targets for c in columns]

    def build_row(dt: float) -> dict[str, object]:
        row: dict[str, object] = {}
        for target in targets:
            row.update({f"{target.label}_{k}": v for k, v in http[target.label].take_interval(dt).items()})
            row.update({f"{target.label}_{k}": v for k, v in ws[target.label].take_interval(dt).items()})
        return row

    def format_row(row: dict[str, object]) -> str:
        parts = []
        for target in targets:
            p95 = row[f"{target.label}_p95_ms"]
            parts.append(
                f"{target.label} {row[f'{target.label}_eps']:>6.1f} ev/s"
                f" ok={row[f'{target.label}_ok']} err={row[f'{target.label}_err']}"
                f" skip={row[f'{target.label}_skipped']}"
                f" p95={'-' if p95 is None else p95}ms ws_rx={row[f'{target.label}_ws_rx']}"
            )
        return f"[+{row['elapsed_s']:>7.1f}s] " + " | ".join(parts)

    reporter = _common.Reporter(out, fieldnames, args.stats_every, build_row, format_row, args.quiet)
    reporter.start()
    print(
        f"event_storm: {args.rate:g} ev/s x {args.batch_size}/批，payload {args.payload_kb:g} KB，"
        f"持续 {_fmt_duration(args.duration)}，seed={seed}",
        flush=True,
    )
    for target in targets:
        print(f"  {target.label:<6} -> {target.base_url}  (WebSocket 闪断 x{args.ws_clients})", flush=True)

    async def deadline() -> None:
        await asyncio.sleep(args.duration)
        stop.set()

    # 到点后置位 stop：生产者立刻退出，各协程收完在途请求后自行返回，TaskGroup 随之结束
    background = [asyncio.create_task(deadline()), asyncio.create_task(reporter.run())]
    try:
        async with asyncio.TaskGroup() as group:
            group.create_task(produce(stop, factory, queues, http, args))
            for index, target in enumerate(targets):
                group.create_task(
                    _run_client_tasks(stop, target, args, http[target.label], ws[target.label], queues[target.label], index)
                )
    finally:
        for task in background:
            task.cancel()
        await asyncio.gather(*background, return_exceptions=True)

    reporter.emit()  # 收尾：补上最后一个不完整间隔
    reporter.close()
    print_summary(targets, http, ws, reporter.elapsed(), out)
    return 0


async def _run_client_tasks(
    stop: asyncio.Event,
    target: _common.Target,
    args: argparse.Namespace,
    http_stats: HttpStats,
    ws_stats: WsStats,
    queue: asyncio.Queue[bytes],
    index: int,
) -> None:
    """一个 Server 对应的所有协程（HTTP 发送 + WebSocket 闪断），共用一个连接池。"""
    rng = random.Random(f"ws-flap:{target.label}:{index}")
    async with _common.new_client(target.base_url, args.timeout, args.concurrency) as client:
        async with asyncio.TaskGroup() as group:
            for _ in range(args.concurrency):
                group.create_task(send(stop, client, queue, http_stats))
            for _ in range(args.ws_clients):
                group.create_task(ws_flap(stop, target, ws_stats, args, rng))


if __name__ == "__main__":
    sys.exit(_common.run_async(main))
