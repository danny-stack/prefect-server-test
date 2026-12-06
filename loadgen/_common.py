"""loadgen 共用的小工具：压测目标解析、HTTP 客户端、按间隔聚合统计并写 CSV。"""
from __future__ import annotations

import argparse
import asyncio
import csv
import signal
import time
import unicodedata
from datetime import UTC, datetime
from pathlib import Path
from typing import Awaitable, Callable

import httpx

# 默认的 A/B 两个 Server：对照组 mem（宿主机 4200）/ 实验组 redis（宿主机 4201）
DEFAULT_SERVERS = "mem=http://127.0.0.1:4200,redis=http://127.0.0.1:4201"


def utcnow_iso() -> str:
    """CSV 里的时间戳列，例如 2026-12-05T06:40:00Z（UTC，秒级）。"""
    return datetime.now(UTC).isoformat(timespec="seconds").replace("+00:00", "Z")


def parse_duration(text: str) -> float:
    """把 '90s' / '20m' / '1.5h' / '45' 解析成秒。"""
    units = {"s": 1.0, "m": 60.0, "h": 3600.0}
    raw = text.strip().lower()
    try:
        if raw and raw[-1] in units:
            return float(raw[:-1]) * units[raw[-1]]
        return float(raw)
    except ValueError:
        raise argparse.ArgumentTypeError(
            f"无法解析时长 {text!r}（示例：90s、20m、1.5h）"
        ) from None


def positive_int(text: str) -> int:
    try:
        value = int(text)
    except ValueError:
        raise argparse.ArgumentTypeError(f"需要整数，收到 {text!r}") from None
    if value <= 0:
        raise argparse.ArgumentTypeError(f"需要正整数，收到 {text!r}")
    return value


def positive_float(text: str) -> float:
    try:
        value = float(text)
    except ValueError:
        raise argparse.ArgumentTypeError(f"需要数字，收到 {text!r}") from None
    if value <= 0:
        raise argparse.ArgumentTypeError(f"需要正数，收到 {text!r}")
    return value


class Target:
    """一个被压测的 Server。label 会成为 CSV 的列名前缀（mem_* / redis_*）。"""

    def __init__(self, label: str, base_url: str) -> None:
        self.label = label
        self.base_url = base_url.rstrip("/")

    @property
    def ws_base(self) -> str:
        """http(s)://... -> ws(s)://..."""
        return "ws" + self.base_url[4:]

    def __repr__(self) -> str:
        return f"Target({self.label!r}, {self.base_url!r})"


def parse_servers(spec: str) -> list[Target]:
    """解析 'mem=http://127.0.0.1:4200,redis=http://127.0.0.1:4201'。"""
    targets: list[Target] = []
    for part in spec.split(","):
        label, sep, url = part.strip().partition("=")
        if not sep or not label.strip() or not url.strip():
            raise argparse.ArgumentTypeError(
                f"无法解析 --servers 的片段 {part!r}，应为 label=http://host:port"
            )
        targets.append(Target(label=label.strip(), base_url=url.strip()))
    return targets


def new_client(base_url: str, timeout: float, concurrency: int) -> httpx.AsyncClient:
    # trust_env=False：压测目标都是本机容器，必须直连。很多开发机的 shell 里配了 http_proxy，
    # 而 no_proxy 常写成 "127.*" 这种 Python 不认的通配形式——不关掉的话请求会悄悄经过代理：
    # 容器重启时代理替上游回 502，错误类型和延迟就都不真实了。
    return httpx.AsyncClient(
        base_url=base_url,
        timeout=httpx.Timeout(timeout, connect=min(5.0, timeout)),
        limits=httpx.Limits(
            max_connections=concurrency + 4, max_keepalive_connections=concurrency
        ),
        trust_env=False,
    )


def percentile(values: list[float], pct: float) -> float | None:
    """最近秩百分位；values 为空时返回 None（CSV 里留空）。"""
    if not values:
        return None
    ordered = sorted(values)
    index = min(len(ordered) - 1, round(pct / 100 * (len(ordered) - 1)))
    return ordered[index]


def round_or_none(value: float | None, digits: int = 1) -> float | None:
    return None if value is None else round(value, digits)


def error_kind(exc: BaseException) -> str:
    """把异常归一成短的错误类别名，便于统计。"""
    if isinstance(exc, httpx.HTTPStatusError):
        return f"http_{exc.response.status_code}"
    if isinstance(exc, httpx.TimeoutException):
        return "timeout"
    if isinstance(exc, httpx.TransportError):
        return type(exc).__name__
    return type(exc).__name__


async def wait_or_stop(stop: asyncio.Event, seconds: float) -> None:
    """最多等 seconds 秒；stop 置位时立刻返回。"""
    try:
        await asyncio.wait_for(stop.wait(), timeout=seconds)
    except TimeoutError:
        pass


def _display_width(text: str) -> int:
    return sum(2 if unicodedata.east_asian_width(char) in "WF" else 1 for char in text)


def render_table(headers: list[str], rows: list[list[str]], widths: list[int]) -> str:
    """按终端显示宽度对齐的文本表格（全角字符占 2 列）：第一列左对齐，其余右对齐。"""
    def pad(text: str, width: int, align_left: bool) -> str:
        gap = " " * max(0, width - _display_width(text))
        return gap + text if align_left else text + gap

    def render(cells: list[str]) -> str:
        first, *rest = cells
        return pad(first, widths[0], False) + "".join(pad(c, w, True) for c, w in zip(rest, widths[1:], strict=True))

    return "\n".join([render(headers), *(render(row) for row in rows)])


class Reporter:
    """每 interval 秒调用一次 row_builder(dt)，把返回的 dict 写进 CSV，并打印一行摘要。

    row_builder 负责按本间隔的实际时长 dt（秒）取出增量指标并清零，Reporter 只负责定时与落盘。
    """

    def __init__(
        self,
        path: Path,
        fieldnames: list[str],
        interval: float,
        row_builder: Callable[[float], dict[str, object]],
        console_format: Callable[[dict[str, object]], str],
        quiet: bool = False,
    ) -> None:
        self.path = path
        self.interval = interval
        self.row_builder = row_builder
        self.console_format = console_format
        self.quiet = quiet
        self._fieldnames = fieldnames
        self._file = None
        self._writer = None
        self._start_perf = 0.0
        self._last_emit_perf = 0.0
        self.rows = 0

    def start(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._file = self.path.open("w", newline="", encoding="utf-8")
        self._writer = csv.DictWriter(
            self._file, fieldnames=self._fieldnames, restval=""
        )
        self._writer.writeheader()
        self._file.flush()
        self._start_perf = time.perf_counter()
        self._last_emit_perf = self._start_perf

    def elapsed(self) -> float:
        return time.perf_counter() - self._start_perf

    def emit(self) -> None:
        now = time.perf_counter()
        dt = now - self._last_emit_perf
        self._last_emit_perf = now
        row = {"ts": utcnow_iso(), "elapsed_s": round(now - self._start_perf, 1)}
        row.update(self.row_builder(dt))
        # 只写表头里声明的列，多出来的键忽略，缺少的键留空
        self._writer.writerow({k: row[k] for k in self._fieldnames if k in row})
        self._file.flush()
        self.rows += 1
        if not self.quiet:
            print(self.console_format(row), flush=True)

    async def run(self) -> None:
        """按固定节拍 emit()，直到被取消。"""
        next_at = time.perf_counter() + self.interval
        while True:
            await asyncio.sleep(max(0.0, next_at - time.perf_counter()))
            self.emit()
            next_at += self.interval
            # 落后太多（例如本机卡顿）时重新对齐，避免连续补发
            if next_at < time.perf_counter():
                next_at = time.perf_counter() + self.interval

    def close(self) -> None:
        if self._file:
            self._file.close()


def add_common_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--servers",
        default=DEFAULT_SERVERS,
        help="被压测的 Server 列表，格式 label=http://host:port，逗号分隔（默认 mem + redis 双栈）",
    )
    parser.add_argument(
        "--stats-every",
        type=positive_float,
        default=5.0,
        help="统计聚合与 CSV 落盘的间隔，秒（默认 5）",
    )
    parser.add_argument(
        "--out",
        default=None,
        help="统计 CSV 输出路径（默认 data/current/<场景名>.csv）",
    )
    parser.add_argument("--quiet", action="store_true", help="不打印每个间隔的摘要行")


def run_async(main: Callable[[asyncio.Event], Awaitable[int]]) -> int:
    """运行 async main(stop)：第一次 Ctrl+C 触发优雅停止，第二次才强制退出。"""

    async def runner() -> int:
        stop = asyncio.Event()
        loop = asyncio.get_running_loop()

        def request_stop(signame: int) -> None:
            if stop.is_set():
                # 已经在收尾了还没退出：恢复默认处理并重发信号，让第二次 Ctrl+C 直接杀进程
                for sig in (signal.SIGINT, signal.SIGTERM):
                    loop.remove_signal_handler(sig)
                    signal.signal(sig, signal.SIG_DFL)
                signal.raise_signal(signame)
                return
            stop.set()

        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, request_stop, sig)
        return await main(stop)

    return asyncio.run(runner())
