"""场景 2：批量空载 Deployment + 定时调度 + Worker 心跳（压 Scheduler & Docket）。

在每个 Server 上（默认对照组 mem + 实验组 redis 各一份）注册 N 个带 1 分钟 Cron 的空壳
Deployment：entrypoint 指向并不存在的代码，没有任何 Worker 会真正执行它们，Flow Run 只会被
Scheduler 不断调度出来、过期后变成 Late。同时让 M 个虚拟 Worker 高频发送心跳（不拉取任务）。

用来观察 Scheduler / Docket 在“大量空载 Deployment”下，memory:// 与 Redis DB 1 的差异。
脚本可重复运行：同名 Deployment 会被服务端 upsert（已排期的 Run 会被清掉重排）。

用法：
    python loadgen/deployment_churn.py                       # 300 个 Deployment，20 个 Worker，持续 30 分钟
    python loadgen/deployment_churn.py --deployments 500 --duration 10m --heartbeat-every 2
"""
from __future__ import annotations

import argparse
import asyncio
import sys
import time
from collections import Counter
from contextlib import AsyncExitStack
from dataclasses import dataclass, field
from pathlib import Path

import _common
import httpx

FLOW_NAME = "lab-churn-noop"
POOL_NAME = "lab-churn-pool"
DEFAULT_OUT = "data/current/deployment_churn.csv"
CREATE_RETRIES = 6      # 注册单个 Deployment 时，传输层错误的最多尝试次数
RETRY_BACKOFF = 0.5     # 重试间隔 = RETRY_BACKOFF × 第几次，秒


@dataclass
class SetupResult:
    created: int = 0
    updated: int = 0
    failed: int = 0
    first_error: str | None = None


@dataclass
class ChurnStats:
    """一个 Server 上的心跳计数与 Flow Run 快照。interval_* 是“本间隔”的增量。"""

    interval_ok: int = 0
    interval_err: int = 0
    interval_latencies: list[float] = field(default_factory=list)
    total_ok: int = 0
    total_err: int = 0
    all_latencies: list[float] = field(default_factory=list)
    errors: Counter[str] = field(default_factory=Counter)
    runs_scheduled: int | None = None
    runs_late: int | None = None

    def take_interval(self) -> dict[str, float | int | None]:
        row = {
            "hb_ok": self.interval_ok,
            "hb_err": self.interval_err,
            "hb_p95_ms": _common.round_or_none(_common.percentile(self.interval_latencies, 95)),
            "runs_scheduled": self.runs_scheduled,
            "runs_late": self.runs_late,
        }
        self.interval_ok = self.interval_err = 0
        self.interval_latencies = []
        return row


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="场景 2：批量空载 Deployment + 定时调度 + Worker 心跳，对称压测多个 Prefect Server。"
    )
    parser.add_argument("--deployments", type=_common.positive_int, default=300, help="每个 Server 注册的空壳 Deployment 数（默认 300）")
    parser.add_argument("--cron", default="* * * * *", help="空壳 Deployment 的 Cron 表达式（默认每分钟）")
    parser.add_argument("--max-scheduled-runs", type=int, default=0, help="每个调度器最多保留的未来 Run 数，0 表示不限制（默认 0）")
    parser.add_argument("--workers", type=_common.positive_int, default=20, help="每个 Server 上发送心跳的虚拟 Worker 数（默认 20）")
    parser.add_argument("--worker-prefix", default="lab-churn-worker", help="虚拟 Worker 名字前缀（默认 lab-churn-worker）")
    parser.add_argument("--heartbeat-every", type=_common.positive_float, default=5.0, help="心跳发送间隔，秒（默认 5）")
    parser.add_argument(
        "--declared-interval",
        type=_common.positive_int,
        default=30,
        help="心跳里向 Server 申报的心跳周期，秒；只要实际发送更频繁，Worker 就保持 ONLINE（默认 30）",
    )
    parser.add_argument("--duration", type=_common.parse_duration, default="30m", help="持续时间，如 90s / 30m / 1h（默认 30m）")
    parser.add_argument("--create-concurrency", type=_common.positive_int, default=8, help="注册 Deployment 时的并发请求数（默认 8）")
    parser.add_argument("--timeout", type=_common.positive_float, default=30.0, help="单个 HTTP 请求超时，秒（默认 30）")
    _common.add_common_arguments(parser)
    parser.set_defaults(out=DEFAULT_OUT)
    args = parser.parse_args(argv)
    if args.max_scheduled_runs < 0:
        parser.error("--max-scheduled-runs 不能为负")
    return args


async def timed_post(client: httpx.AsyncClient, url: str, payload: dict) -> tuple[httpx.Response, float]:
    started = time.perf_counter()
    response = await client.post(url, json=payload)
    return response, (time.perf_counter() - started) * 1000


async def ensure_flow(client: httpx.AsyncClient) -> str:
    # Prefect 的“创建”类路由挂在前缀根路径上，必须带尾斜杠（不带会得到 307 重定向）
    response = await client.post("/api/flows/", json={"name": FLOW_NAME, "tags": ["lab", "churn"]})
    if response.status_code not in (200, 201):
        raise RuntimeError(f"创建 Flow 失败: HTTP {response.status_code} {response.text[:200]}")
    return response.json()["id"]


async def ensure_work_pool(client: httpx.AsyncClient) -> None:
    # 空的 base_job_template 是合法值；type=process 只是最普通的一种池子，不会有 Worker 来消费
    response = await client.post("/api/work_pools/", json={"name": POOL_NAME, "type": "process"})
    if response.status_code not in (200, 201, 409):
        raise RuntimeError(f"创建 Work Pool 失败: HTTP {response.status_code} {response.text[:200]}")


def deployment_payload(args: argparse.Namespace, flow_id: str, index: int) -> dict:
    schedule: dict = {"cron": args.cron}
    if args.max_scheduled_runs:
        schedule["max_scheduled_runs"] = args.max_scheduled_runs
    return {
        "name": f"lab-churn-{index:04d}",
        "flow_id": flow_id,
        "entrypoint": "lab_churn/noop.py:noop",  # 故意指向不存在的代码
        "path": "/opt/prefect/lab-churn",
        "description": "deployment_churn.py 创建的空壳 Deployment，用于压测 Scheduler / Docket",
        "tags": ["lab", "churn"],
        "paused": False,
        "work_pool_name": POOL_NAME,  # 不指定 work_queue_name，落到池子的默认队列
        "pull_steps": [],
        "parameters": {},
        "parameter_openapi_schema": {"type": "object", "properties": {}},
        "enforce_parameter_schema": False,
        "schedules": [{"schedule": schedule, "active": True, "slug": "default"}],
    }


async def register_deployments(
    client: httpx.AsyncClient, args: argparse.Namespace, flow_id: str, result: SetupResult
) -> None:
    semaphore = asyncio.Semaphore(args.create_concurrency)

    async def one(index: int) -> None:
        async with semaphore:
            response = None
            for attempt in range(1, CREATE_RETRIES + 1):
                try:
                    response, _ = await timed_post(client, "/api/deployments/", deployment_payload(args, flow_id, index))
                    break
                except httpx.HTTPError as exc:
                    # 主机很忙时单个请求可能超时，或者撞上服务端关闭空闲的 keep-alive 连接。
                    # 注册是幂等的 upsert，重试是安全的；重试到底才算失败。
                    if attempt == CREATE_RETRIES:
                        result.failed += 1
                        if result.first_error is None:
                            result.first_error = f"{_common.error_kind(exc)}（重试 {CREATE_RETRIES} 次后）"
                        return
                    await asyncio.sleep(RETRY_BACKOFF * attempt)
        # 服务端对 (flow_id, name) 做 upsert：201 = 新建，200 = 同名已存在被更新
        if response.status_code == 201:
            result.created += 1
        elif response.status_code == 200:
            result.updated += 1
        else:
            result.failed += 1
            if result.first_error is None:
                result.first_error = f"HTTP {response.status_code} {response.text[:200]}"

    await asyncio.gather(*(one(index) for index in range(args.deployments)))


async def setup_target(client: httpx.AsyncClient, args: argparse.Namespace) -> SetupResult:
    flow_id = await ensure_flow(client)
    await ensure_work_pool(client)
    result = SetupResult()
    await register_deployments(client, args, flow_id, result)
    return result


async def count_runs(client: httpx.AsyncClient, state: str, before: str | None = None) -> int | None:
    """统计本脚本 Flow 在指定状态下的 Flow Run 数；查询失败返回 None（CSV 留空）。

    before 不为空时只统计计划开始时间早于它的 Run。
    """
    flow_runs: dict = {"operator": "and_", "state": {"operator": "and_", "type": {"any_": [state]}}}
    if before is not None:
        flow_runs["expected_start_time"] = {"before_": before}
    body = {"flows": {"operator": "and_", "name": {"any_": [FLOW_NAME]}}, "flow_runs": flow_runs}
    try:
        response = await client.post("/api/flow_runs/count", json=body)
        return response.json() if response.status_code == 200 else None
    except httpx.HTTPError:
        return None


async def heartbeats(stop: asyncio.Event, client: httpx.AsyncClient, args: argparse.Namespace, st: ChurnStats) -> None:
    url = f"/api/work_pools/{POOL_NAME}/workers/heartbeat"
    workers = [f"{args.worker_prefix}-{index:03d}" for index in range(args.workers)]
    while not stop.is_set():
        results = await asyncio.gather(
            *(
                timed_post(client, url, {"name": worker, "heartbeat_interval_seconds": args.declared_interval})
                for worker in workers
            ),
            return_exceptions=True,
        )
        for result in results:
            if isinstance(result, BaseException):
                st.interval_err += 1
                st.total_err += 1
                st.errors[_common.error_kind(result)] += 1
                continue
            response, latency_ms = result
            st.interval_latencies.append(latency_ms)
            st.all_latencies.append(latency_ms)
            if response.status_code == 204:
                st.interval_ok += 1
                st.total_ok += 1
            else:
                st.interval_err += 1
                st.total_err += 1
                st.errors[f"http_{response.status_code}"] += 1
        await _common.wait_or_stop(stop, args.heartbeat_every)


async def poll_runs(stop: asyncio.Event, client: httpx.AsyncClient, args: argparse.Namespace, st: ChurnStats) -> None:
    while not stop.is_set():
        st.runs_scheduled = await count_runs(client, "SCHEDULED")
        # Late 的 Run 的 state.type 仍然是 SCHEDULED（按 type=LATE 过滤会得到 422），
        # 所以“已过期未执行”要用“计划开始时间早于现在”来判定。
        st.runs_late = await count_runs(client, "SCHEDULED", before=_common.utcnow_iso())
        await _common.wait_or_stop(stop, args.stats_every)


def _fmt_ms(value: float | None) -> str:
    return "-" if value is None else f"{value:.1f} ms"


def print_summary(
    targets: list[_common.Target],
    setup: dict[str, SetupResult],
    stats: dict[str, ChurnStats],
    seconds: float,
    out: Path,
) -> None:
    print(f"\n==== deployment_churn 汇总（{seconds / 60:.1f} 分钟）====")
    rows = []
    for target in targets:
        result, st = setup[target.label], stats[target.label]
        p95 = _common.percentile(st.all_latencies, 95)
        rows.append(
            [
                target.label,
                f"{result.created:,}",
                f"{result.updated:,}",
                f"{result.failed:,}",
                f"{st.total_ok:,}",
                f"{st.total_err:,}",
                _fmt_ms(p95),
                "-" if st.runs_scheduled is None else f"{st.runs_scheduled:,}",
                "-" if st.runs_late is None else f"{st.runs_late:,}",
            ]
        )
    print(
        _common.render_table(
            ["目标", "Deployment 新建", "更新", "失败", "心跳成功", "心跳失败", "心跳 p95", "Scheduled", "Late"],
            rows,
            [12, 18, 8, 8, 12, 12, 12, 12, 10],
        )
    )
    for target in targets:
        if setup[target.label].first_error:
            print(f"{target.label} 注册失败示例: {setup[target.label].first_error}")
        if stats[target.label].errors:
            detail = ", ".join(f"{kind}={count}" for kind, count in stats[target.label].errors.most_common())
            print(f"{target.label} 心跳错误明细: {detail}")
    print(f"CSV: {out}")


async def main(stop: asyncio.Event) -> int:
    args = parse_args()
    out = Path(args.out)
    targets = _common.parse_servers(args.servers)
    stats = {t.label: ChurnStats() for t in targets}

    columns = ["hb_ok", "hb_err", "hb_p95_ms", "runs_scheduled", "runs_late"]
    fieldnames = ["ts", "elapsed_s"] + [f"{t.label}_{c}" for t in targets for c in columns]

    def build_row(dt: float) -> dict[str, object]:
        row: dict[str, object] = {}
        for target in targets:
            row.update({f"{target.label}_{k}": v for k, v in stats[target.label].take_interval().items()})
        return row

    def format_row(row: dict[str, object]) -> str:
        parts = []
        for target in targets:
            p95 = row[f"{target.label}_hb_p95_ms"]
            parts.append(
                f"{target.label} hb {row[f'{target.label}_hb_ok']}/{row[f'{target.label}_hb_err']}"
                f" p95={'-' if p95 is None else p95}ms"
                f" runs scheduled={row[f'{target.label}_runs_scheduled']} late={row[f'{target.label}_runs_late']}"
            )
        return f"[+{row['elapsed_s']:>7.1f}s] " + " | ".join(parts)

    # 阶段 1：注册（计时从注册完成后才开始）
    async with AsyncExitStack() as stack:
        clients = {}
        for target in targets:
            clients[target.label] = await stack.enter_async_context(
                _common.new_client(target.base_url, args.timeout, args.workers)
            )
        print(f"注册空壳 Deployment：每个 Server {args.deployments} 个（cron={args.cron!r}）...", flush=True)
        started = time.perf_counter()
        setup_results = await asyncio.gather(
            *(setup_target(clients[t.label], args) for t in targets)
        )
        setup = {t.label: result for t, result in zip(targets, setup_results, strict=True)}
        for target in targets:
            result = setup[target.label]
            print(
                f"  {target.label}: 新建 {result.created}，更新 {result.updated}，失败 {result.failed}"
                + (f"  <- {result.first_error}" if result.first_error else ""),
                flush=True,
            )
        print(f"注册耗时 {time.perf_counter() - started:.1f}s", flush=True)

        # 阶段 2：心跳 + 观察
        reporter = _common.Reporter(out, fieldnames, args.stats_every, build_row, format_row, args.quiet)
        reporter.start()
        print(
            f"{args.workers} 个虚拟 Worker 每 {args.heartbeat_every:g}s 心跳一次，持续 {args.duration / 60:g} 分钟",
            flush=True,
        )

        async def deadline() -> None:
            await asyncio.sleep(args.duration)
            stop.set()

        background = [asyncio.create_task(deadline()), asyncio.create_task(reporter.run())]
        try:
            async with asyncio.TaskGroup() as group:
                for target in targets:
                    group.create_task(_run_target(stop, clients[target.label], args, stats[target.label]))
        finally:
            for task in background:
                task.cancel()
            await asyncio.gather(*background, return_exceptions=True)
        reporter.emit()  # 收尾：补上最后一个不完整间隔
        reporter.close()
        print_summary(targets, setup, stats, reporter.elapsed(), out)
    return 0


async def _run_target(stop: asyncio.Event, client: httpx.AsyncClient, args: argparse.Namespace, st: ChurnStats) -> None:
    async with asyncio.TaskGroup() as group:
        group.create_task(heartbeats(stop, client, args, st))
        group.create_task(poll_runs(stop, client, args, st))


if __name__ == "__main__":
    sys.exit(_common.run_async(main))
