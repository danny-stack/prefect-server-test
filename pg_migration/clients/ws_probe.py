"""补充探针：SDK 的 WebSocket 订阅者能否收到一条由 REST 直接 POST 进来的事件。
先起读取协程再去 POST（事件到得太早、订阅者还没开始迭代时会被丢掉）。"""
import asyncio
import json
import os
import sys
import uuid
from datetime import UTC, datetime

import httpx

import prefect
from prefect.events.clients import PrefectEventSubscriber
from prefect.events.filters import EventFilter, EventNameFilter

PREFIX = "lab.wsprobe"


async def reader(subscriber, result: list) -> None:
    try:
        async for received in subscriber:
            result.append(received.event)
            print(f"订阅者收到: {received.event}", flush=True)
            return
    except Exception as exc:  # noqa: BLE001
        print(f"订阅者读取出错: {type(exc).__name__}: {str(exc)[:300]}", flush=True)


async def main() -> int:
    api = os.environ["PREFECT_API_URL"].rstrip("/")
    print("SDK", prefect.__version__, "| subscriber api_url =", api, flush=True)
    subscriber = PrefectEventSubscriber(api_url=api, filter=EventFilter(event=EventNameFilter(prefix=[PREFIX])))
    try:
        async with subscriber:
            print("订阅已建立", flush=True)
            result: list = []
            task = asyncio.create_task(reader(subscriber, result))
            await asyncio.sleep(3)
            event = {
                "occurred": datetime.now(UTC).isoformat(),
                "event": f"{PREFIX}.rest",
                "resource": {"prefect.resource.id": f"{PREFIX}.x", "prefect.resource.name": "wsprobe"},
                "id": str(uuid.uuid4()),
                "payload": {"n": 1},
            }
            async with httpx.AsyncClient(trust_env=False, timeout=10) as http:
                response = await http.post(f"{api}/events", content=json.dumps([event]), headers={"Content-Type": "application/json"})
            print("REST POST /api/events ->", response.status_code, flush=True)
            await asyncio.sleep(20)
            task.cancel()
            print("结果: " + ("收到" if result else "20 秒内没有收到任何事件"), flush=True)
            return 0 if result else 2
    except Exception as exc:  # noqa: BLE001
        print(f"订阅失败: {type(exc).__name__}: {str(exc)[:300]}", flush=True)
        return 3


sys.exit(asyncio.run(main()))
