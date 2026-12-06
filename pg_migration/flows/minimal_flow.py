"""迁移演练用的最小 Flow：带参数、若干 Task、一个子 Flow、一定量的日志。

3.6.8 和 3.9.6 的 SDK / Worker 都要能跑它，所以只用两个版本都稳定存在的 API：
flow / task / get_run_logger。Deployment 指向 path=/lab/flows、entrypoint=minimal_flow.py:minimal_flow。
"""
from __future__ import annotations

import time

from prefect import flow, get_run_logger, task

LOG_LINES_PER_TASK = 5
LOG_LINES_PER_FLOW = 10


@task(retries=1)
def crunch(index: int, seconds: float = 0.05) -> int:
    logger = get_run_logger()
    for line in range(LOG_LINES_PER_TASK):
        logger.info("crunch(%s) line %d: something happened", index, line)
    time.sleep(seconds)
    return index * index


@flow
def subflow(seed: int) -> int:
    logger = get_run_logger()
    logger.info("subflow seed=%d", seed)
    return sum(crunch(i, seconds=0.01) for i in range(3))


@flow
def minimal_flow(name: str = "lab", rounds: int = 5) -> int:
    """每个 Task 5 行日志 + 5 个 Task + 1 个子 Flow（3 个 Task）+ Flow 自己 10 行日志。"""
    logger = get_run_logger()
    logger.info("hello %s", name)
    total = 0
    for index in range(rounds):
        total += crunch(index)
    total += subflow(seed=rounds)
    for line in range(LOG_LINES_PER_FLOW):
        logger.info("flow log line %d: wrapping up", line)
    return total
