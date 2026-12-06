"""造数：用 3.6.8 的真实 SDK 注册工作池 / Deployment，并由真实 Worker 执行一批最小 Flow。

在 client-368 容器里运行（PREFECT_API_URL 指向 server-368）：

    register                建工作池 mig-pool 和两个存量 Deployment（legacy-minimal、legacy-nightly），定时全部暂停
    run --count 150         通过 Worker 执行 150 次 legacy-minimal，产生 task_run / task_run_state / log

存量 Deployment 留在快照里，供 PG-5 的“升级前已存在的旧 Deployment”场景使用。
"""
from __future__ import annotations

import argparse
import asyncio
import sys
from collections import Counter

from prefect.client.orchestration import get_client
from prefect.client.schemas.actions import DeploymentScheduleCreate, WorkPoolCreate
from prefect.client.schemas.filters import FlowRunFilter
from prefect.exceptions import ObjectAlreadyExists, ObjectNotFound
from prefect.states import Scheduled

POOL = "mig-pool"
FLOW_NAME = "minimal-flow"
DEPLOYMENTS = (
    ("legacy-minimal", {"name": "legacy", "rounds": 5}, "*/10 * * * *"),
    ("legacy-nightly", {"name": "nightly", "rounds": 3}, "0 3 * * *"),
)


async def register(client) -> None:
    try:
        await client.read_work_pool(POOL)
    except ObjectNotFound:
        await client.create_work_pool(WorkPoolCreate(name=POOL, type="process"))
    flow_id = await client.create_flow_from_name(FLOW_NAME)
    for name, parameters, cron in DEPLOYMENTS:
        try:
            await client.read_deployment_by_name(name=f"{FLOW_NAME}/{name}")
            print(f"deployment {name} 已存在，跳过")
            continue
        except ObjectNotFound:
            pass
        deployment_id = await client.create_deployment(
            flow_id=flow_id,
            name=name,
            work_pool_name=POOL,
            path="/lab/flows",
            entrypoint="minimal_flow.py:minimal_flow",
            parameters=parameters,
            schedules=[DeploymentScheduleCreate(schedule={"cron": cron}, active=False)],
            paused=False,
        )
        print(f"deployment {name} -> {deployment_id}")


async def run_batch(client, count: int) -> None:
    deployment = await client.read_deployment_by_name(name=f"{FLOW_NAME}/{DEPLOYMENTS[0][0]}")
    runs = [
        await client.create_flow_run_from_deployment(
            deployment.id, state=Scheduled(), parameters={"name": f"seed-{index}", "rounds": 3 + index % 4}
        )
        for index in range(count)
    ]
    print(f"已创建 {len(runs)} 个 Flow Run，等待 Worker 执行……", flush=True)
    pending = {run.id for run in runs}
    deadline = asyncio.get_running_loop().time() + 900
    states: Counter[str] = Counter()
    announced = len(pending)
    while pending and asyncio.get_running_loop().time() < deadline:
        await asyncio.sleep(2)
        for run_id in list(pending):
            run = await client.read_flow_run(run_id)
            if run.state and run.state.is_final():
                states[run.state.type.value] += 1
                pending.discard(run_id)
        if len(pending) <= announced - 25:
            announced = len(pending)
            print(f"  剩余 {len(pending)}", flush=True)
    if pending:
        states["<超时未完成>"] += len(pending)
    print("最终状态分布:", dict(states))


async def main(args: argparse.Namespace) -> int:
    async with get_client() as client:
        if args.command == "register":
            await register(client)
        else:
            await run_batch(client, args.count)
    return 0


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="用 3.6.8 的 SDK 建工作池 / Deployment，并由 Worker 执行一批 Flow。")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("register", help="注册工作池和存量 Deployment")
    run = commands.add_parser("run", help="创建 Flow Run 并等待 Worker 执行完")
    run.add_argument("--count", type=int, default=150)
    return parser.parse_args(argv)


if __name__ == "__main__":
    try:
        sys.exit(asyncio.run(main(parse_args())))
    except KeyboardInterrupt:
        sys.exit(130)
