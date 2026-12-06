"""通过 REST 往 Server 写一批“升级后的新数据”（在 client-396 或 client-368 容器里运行）。

只发 HTTP，不经过 SDK，所以哪个版本的镜像都能跑：

    --runs 30     从存量 Deployment legacy/minimal 发起 30 个 Flow Run，等它们到终态（需要 Worker 在线）
    --events 200  POST /api/events 发 200 条事件
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
import uuid

import httpx

LEGACY = ("minimal-flow", "legacy-minimal")   # seed.sh 留下的存量 Deployment（flow 名, Deployment 名）
FINAL_STATES = {"COMPLETED", "FAILED", "CRASHED", "CANCELLED", "TIMED_OUT"}


async def main(args: argparse.Namespace) -> int:
    base = os.environ["PREFECT_API_URL"].rstrip("/")
    states: dict[str, int] = {}
    async with httpx.AsyncClient(base_url=base, trust_env=False, timeout=30) as http:
        if args.runs:
            response = await http.get(f"/deployments/name/{LEGACY[0]}/{LEGACY[1]}")
            response.raise_for_status()
            deployment_id = response.json()["id"]
            runs = []
            for index in range(args.runs):
                response = await http.post(
                    f"/deployments/{deployment_id}/create_flow_run",
                    json={"state": {"type": "SCHEDULED", "name": "Scheduled"}, "parameters": {"name": f"noise-{index}", "rounds": 2}},
                )
                response.raise_for_status()
                runs.append(uuid.UUID(response.json()["id"]))
            print(f"已发起 {len(runs)} 个 Flow Run，等待终态……", flush=True)
            # 逐个 GET /flow_runs/{id} 读 state.type。原来用 /flow_runs/filter 带状态类型过滤，
            # 3.9.6 会回 422（Unprocessable Entity）；逐个读不依赖过滤体的格式，哪个版本的 Server 都能用。
            pending = set(runs)
            for _ in range(120):
                await asyncio.sleep(3)
                for run in list(pending):
                    response = await http.get(f"/flow_runs/{run}")
                    response.raise_for_status()
                    state_type = (response.json().get("state") or {}).get("type")   # 状态在 state 对象里，没有顶层 state_type
                    if state_type in FINAL_STATES:
                        states[state_type] = states.get(state_type, 0) + 1
                        pending.discard(run)
                if not pending:
                    break
            if pending:
                states["<超时未完成>"] = len(pending)
            print("终态分布:", states)
        if args.events:
            accepted = 0
            for batch in range((args.events + 49) // 50):
                events = [
                    {
                        "occurred": "2026-12-06T00:00:00Z",
                        "event": f"lab.noise.{index % 5}",
                        "resource": {"prefect.resource.id": f"lab.noise.{index % 50}", "prefect.resource.name": f"noise-{index % 50}"},
                        "payload": {"index": index, "note": "x" * 200},
                        "id": str(uuid.uuid4()),
                    }
                    for index in range(batch * 50, min((batch + 1) * 50, args.events))
                ]
                response = await http.post("/events", content=json.dumps(events), headers={"Content-Type": "application/json"})
                accepted += response.status_code == 204
            print(f"事件批次：{accepted} 个被接受（204）")
    return 0


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="通过 REST 写一批 Flow Run 和事件。")
    parser.add_argument("--runs", type=int, default=0, help="发起多少个 Flow Run（默认 0）")
    parser.add_argument("--events", type=int, default=0, help="发多少条事件（默认 0）")
    return parser.parse_args(argv)


if __name__ == "__main__":
    sys.exit(asyncio.run(main(parse_args())))
