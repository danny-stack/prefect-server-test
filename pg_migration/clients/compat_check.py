"""PG-5：Client / Worker 混跑的全链路检查（在 client-368 或 client-396 容器里运行）。

PREFECT_API_URL 指向哪个版本的 Server，本脚本就用当前容器里的 SDK 对它走一遍：

    register      SDK 新注册 Deployment（定时暂停）并读回
    run-existing  对升级前就存在的旧 Deployment 发起 Flow Run，由同版本的 Worker 执行，核对终态 / Task / 日志
    run-new       对刚注册的新 Deployment 做同样的事
    local-run     在本进程里直接运行 Flow（临时运行），由 Server 记录状态和日志
    events        用 SDK 发事件，再用 SDK 的 read_events 读回
    websocket     用 SDK 的 PrefectEventSubscriber 订阅 /api/events/out，发一条事件并等它送达

每一步输出一行 PASS / FAIL，失败时带异常类型和响应片段；--steps 选择要跑的步骤（逗号分隔，默认全部）。
run-* 两步需要同版本的 Worker 已经在 mig-pool 上运行（由 pg5_mixed.sh 负责）。退出码 = 失败的步数。
"""
from __future__ import annotations

import argparse
import asyncio
import os
import sys
import traceback
import uuid
from dataclasses import dataclass, field

import httpx
from prefect.client.orchestration import get_client
from prefect.client.schemas.actions import DeploymentScheduleCreate, WorkPoolCreate
from prefect.client.schemas.filters import FlowFilter, FlowRunFilter, LogFilter
from prefect.events import emit_event
from prefect.events.clients import PrefectEventSubscriber
from prefect.events.filters import EventFilter, EventNameFilter
from prefect.exceptions import ObjectNotFound
from prefect.states import Scheduled, StateType

POOL = "mig-pool"
FLOW = "minimal-flow"
LEGACY = f"{FLOW}/legacy-minimal"
ALL_STEPS = ("register", "run-existing", "run-new", "local-run", "events", "websocket")


@dataclass
class Context:
    tag: str
    server_version: str = "?"
    results: list[tuple[str, bool, str]] = field(default_factory=list)
    flow_id: uuid.UUID | None = None
    new_deployment_id: uuid.UUID | None = None
    legacy_deployment_id: uuid.UUID | None = None

    def record(self, step: str, ok: bool, detail: str) -> None:
        self.results.append((step, ok, detail))
        print(f"{'PASS' if ok else 'FAIL'} {step}: {detail}", flush=True)


def describe(exc: BaseException) -> str:
    """异常压成一行：类型 + 响应里的错误片段。"""
    text = f"{type(exc).__name__}: {exc}"
    response = getattr(exc, "response", None)
    if response is not None:
        try:
            body = response.text
        except Exception:  # noqa: BLE001 - 只是为了记录
            body = "<读不到响应体>"
        text += f" | HTTP {response.status_code} {body[:600]}"
    return text.replace("\n", " ")[:1100]


async def ensure_flow(client, ctx: Context) -> uuid.UUID:
    if ctx.flow_id is None:
        ctx.flow_id = await client.create_flow_from_name(FLOW)
    return ctx.flow_id


async def step_register(client, ctx: Context) -> None:
    """SDK 新注册一个 Deployment（挂在 mig-pool 上，定时暂停），再读回来核对。"""
    name = f"compat-{ctx.tag}"   # Deployment 名里不能带斜杠：SDK 的 read_deployment_by_name 只接受 <flow>/<deployment> 两段
    try:
        await client.read_work_pool(POOL)
    except ObjectNotFound:
        await client.create_work_pool(WorkPoolCreate(name=POOL, type="process"))
    flow_id = await ensure_flow(client, ctx)
    try:
        existing = await client.read_deployment_by_name(name=f"{FLOW}/{name}")
        await client.delete_deployment(existing.id)
    except ObjectNotFound:
        pass
    deployment_id = await client.create_deployment(
        flow_id=flow_id,
        name=name,
        work_pool_name=POOL,
        path="/lab/flows",
        entrypoint="minimal_flow.py:minimal_flow",
        parameters={"name": ctx.tag, "rounds": 2},
        schedules=[DeploymentScheduleCreate(schedule={"cron": "*/10 * * * *"}, active=False)],
        paused=False,
    )
    readback = await client.read_deployment(deployment_id)
    ctx.new_deployment_id = deployment_id
    ctx.record(
        "register",
        readback.id == deployment_id and readback.work_pool_name == POOL,
        f"Deployment {FLOW}/{name} -> {deployment_id}；读回 work_pool_name={readback.work_pool_name!r}，"
        f"schedule active={readback.schedules[0].active if readback.schedules else None}",
    )


async def wait_final(client, run_id, timeout: float):
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        run = await client.read_flow_run(run_id)
        if run.state and run.state.is_final():
            return run
        await asyncio.sleep(2)
    return await client.read_flow_run(run_id)


async def run_one(client, ctx: Context, step: str, deployment_id: uuid.UUID) -> None:
    """对一个 Deployment 发起 Flow Run，等它到终态，再核对 Task Run 和日志。"""
    run = await client.create_flow_run_from_deployment(
        deployment_id, state=Scheduled(), parameters={"name": f"{step}-{uuid.uuid4().hex[:6]}", "rounds": 2}
    )
    final = await wait_final(client, run.id, 120)
    state = final.state.type if final and final.state else None
    if state != StateType.COMPLETED:
        detail = f"Flow Run {run.id} 的终态是 {state}"
        if final and final.state and not final.state.is_final():
            detail += f"（120s 内没到终态，最后状态 {final.state.name}；Worker 没有领走？）"
        ctx.record(step, False, detail)
        return
    # 嵌套过滤条件直接用字典：FlowIdFilter / FlowRunIdFilter 这类类名在 3.6.8 和 3.9.6 的客户端包里位置不一样
    # （3.6.8 里根本没有 prefect.client.schemas.filters.FlowIdFilter），字典写法两个版本都能被 pydantic 接受
    task_runs = await client.read_task_runs(flow_run_filter=FlowRunFilter(id={"any_": [run.id]}))
    logs = await client.read_logs(log_filter=LogFilter(flow_run_id={"any_": [run.id]}), limit=200)   # 接口上限 200
    # rounds=2：父 Run 名下直接只有 crunch-0、crunch-1 两个 Task（子 Flow 的 3 个 Task 挂在子 Run 上），
    # 日志是 Flow 自己的 10 行 + 每个 Task 5 行。Task / 日志的 flow_run_id 过滤都只算这一个 Run。
    ok = len(task_runs) >= 2 and len(logs) >= 10
    ctx.record(step, ok, f"Completed；{len(task_runs)} 个 Task Run（期望 ≥ 2），{len(logs)} 行日志（期望 ≥ 10）")


async def step_run_existing(client, ctx: Context) -> None:
    await run_one(client, ctx, "run-existing", ctx.legacy_deployment_id)


async def step_run_new(client, ctx: Context) -> None:
    await run_one(client, ctx, "run-new", ctx.new_deployment_id)


async def step_local(client, ctx: Context) -> None:
    """在本进程里直接跑一次 Flow（临时运行），看 Server 记没记到。"""
    sys.path.insert(0, "/lab/flows")
    from minimal_flow import minimal_flow

    flow_id = await ensure_flow(client, ctx)
    before = await client.count_flow_runs(flow_filter=FlowFilter(id={"any_": [flow_id]}))
    value = await asyncio.to_thread(minimal_flow, name=f"local-{ctx.tag}", rounds=2)
    await asyncio.sleep(2)
    after = await client.count_flow_runs(flow_filter=FlowFilter(id={"any_": [flow_id]}))
    # rounds=2 时返回 crunch(0) + crunch(1) + 子 Flow 的 (0 + 1 + 4) = 0 + 1 + 5 = 6；
    # 子 Flow 是另一个 flow（subflow），所以按 flow 数 minimal-flow 的 Run 只多出父 Run 这 1 条。
    # 过滤要用 flow_filter（flows 那一组）：3.6.8 客户端的 FlowRunFilter 没有 flow_id 字段，写在那里会被静默丢掉，等于不过滤。
    ctx.record(
        "local-run",
        after - before == 1 and value == 6,
        f"返回值 {value}（期望 6）；该 Flow 的 Flow Run 数 {before} -> {after}（期望 +1，子 Flow 的 Run 属于另一个 flow）",
    )


async def step_events(client, ctx: Context) -> None:
    """SDK 发事件、SDK 读回。"""
    prefix = f"lab.compat.{ctx.tag}"
    for index in range(20):
        emit_event(
            event=f"{prefix}.tick",
            resource={"prefect.resource.id": f"lab.compat.{ctx.tag}", "prefect.resource.name": ctx.tag},
            payload={"index": index},
        )
    # 事件是异步批量落库的，最多等 30s
    received = 0
    for _ in range(10):
        await asyncio.sleep(3)
        received = len((await client.read_events(filter=EventFilter(event=EventNameFilter(prefix=[prefix])), limit=50)).events)
        if received >= 20:
            break
    ctx.record("events", received >= 20, f"SDK 发 20 条事件，read_events 读回 {received} 条")


async def step_websocket(client, ctx: Context) -> None:
    """SDK 的 WebSocket 订阅者能不能收到实时事件。"""
    prefix = f"lab.compat.ws.{ctx.tag}"
    subscriber = PrefectEventSubscriber(
        api_url=os.environ["PREFECT_API_URL"], filter=EventFilter(event=EventNameFilter(prefix=[prefix]))
    )
    async with subscriber:
        await asyncio.sleep(3)  # 等握手和过滤器就位
        emit_event(
            event=f"{prefix}.hello",
            resource={"prefect.resource.id": f"lab.compat.ws.{ctx.tag}", "prefect.resource.name": ctx.tag},
        )
        try:
            async with asyncio.timeout(20):
                async for event in subscriber:
                    ctx.record("websocket", True, f"订阅 /api/events/out 收到 {event.event}")
                    return
        except TimeoutError:
            ctx.record("websocket", False, "发了 1 条事件，20s 内订阅者没收到")


STEPS = {
    "register": step_register,
    "run-existing": step_run_existing,
    "run-new": step_run_new,
    "local-run": step_local,
    "events": step_events,
    "websocket": step_websocket,
}


async def main(args: argparse.Namespace) -> int:
    tag = args.tag or f"sdk{os.environ.get('SDK_TAG', '')}"
    ctx = Context(tag=tag)
    base = os.environ["PREFECT_API_URL"].rstrip("/")
    async with httpx.AsyncClient(trust_env=False, timeout=10) as http:
        try:
            health = await http.get(f"{base}/health")
            version = await http.get(f"{base}/version")   # 版本接口是 /api/version（/api/server_version 两个版本都是 404）
        except httpx.HTTPError as exc:  # 连不上就把话说明白，别只剩一个 traceback
            print(f"FAIL connect: 连不上 Server {base}：{type(exc).__name__}: {exc}")
            print(f"SUMMARY client={tag} server=? steps=1 failed=1")
            return 1
        ctx.server_version = version.text.strip().strip('"') if version.status_code == 200 else f"HTTP {version.status_code}"
        print(f"客户端 SDK: {_sdk_version()}；Server {base}: /api/health {health.status_code}，/api/version {ctx.server_version}")

    steps = [s for s in (args.steps.split(",") if args.steps else ALL_STEPS) if s]
    unknown = [s for s in steps if s not in ALL_STEPS]
    if unknown:
        sys.exit(f"未知步骤 {unknown}，可选 {ALL_STEPS}")

    async with get_client() as client:
        try:
            ctx.legacy_deployment_id = (await client.read_deployment_by_name(name=LEGACY)).id
        except Exception as exc:  # noqa: BLE001 - 读不到存量 Deployment 时记录并继续
            print(f"提示：读不到存量 Deployment {LEGACY}：{describe(exc)}")
        # register 和后面的步骤跑在两个进程里（pg5_mixed.sh 先 register、起了 Worker 再跑其余步骤），
        # 所以这里按名字把本客户端注册的 Deployment 读回来
        if "run-new" in steps and ctx.new_deployment_id is None:
            try:
                ctx.new_deployment_id = (await client.read_deployment_by_name(name=f"{FLOW}/compat-{tag}")).id
            except Exception as exc:  # noqa: BLE001 - 读不到就按“没注册”记录
                print(f"提示：读不到本客户端注册的 Deployment {FLOW}/compat-{tag}：{describe(exc)}")
        for name in steps:
            if name == "run-new" and ctx.new_deployment_id is None:
                ctx.record(name, False, "还没注册新 Deployment（需要先跑 register）")
                continue
            if name == "run-existing" and ctx.legacy_deployment_id is None:
                ctx.record(name, False, "库里没有存量 Deployment，跳过")
                continue
            try:
                await STEPS[name](client, ctx)
            except Exception as exc:  # noqa: BLE001 - 每一步的失败都要落进报告
                traceback.print_exc()
                ctx.record(name, False, describe(exc))

    failed = sum(1 for _, ok, _ in ctx.results if not ok)
    print(f"SUMMARY client={tag} server={ctx.server_version} steps={len(ctx.results)} failed={failed}")
    return failed


def _sdk_version() -> str:
    import prefect

    return prefect.__version__


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Client / Worker 混跑的全链路检查。")
    parser.add_argument("--steps", default="", help=f"逗号分隔的步骤，默认全部：{', '.join(ALL_STEPS)}")
    parser.add_argument("--tag", default="", help="标识本次客户端的标签（默认取环境变量 SDK_TAG）")
    return parser.parse_args(argv)


if __name__ == "__main__":
    sys.exit(asyncio.run(main(parse_args())))
