"""本地压测：把编排链路（图执行 + 事件 + 工具 + 幂等）的自身开销测出来。

口径必须说清楚：单进程、本地存储、mock 模型，不含网络与真实模型延迟，
因此测的是"运行时开销"，不是端到端产品吞吐。
"""

from __future__ import annotations

import argparse
import asyncio
import pathlib
import statistics
import sys
import time

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))

from langgraph.checkpoint.memory import MemorySaver

from agentflow.agent.graph import GraphDeps, build_graph
from agentflow.agent.runtime import AgentRuntime
from agentflow.approval import ApprovalService
from agentflow.config import Settings
from agentflow.events import EventBus
from agentflow.llm import build_chat_model, build_embedder
from agentflow.memory.service import MemoryService
from agentflow.storage import build_stores
from agentflow.tools import ToolExecutor, build_registry


def _percentile(values: list[float], ratio: float) -> float:
    ordered = sorted(values)
    index = min(len(ordered) - 1, int(round(ratio * (len(ordered) - 1))))
    return ordered[index]


async def run(concurrency: int, rounds: int, query: str) -> dict:
    settings = Settings(store="local", redis_url=None)
    stores = await build_stores(settings)
    bus = EventBus(stores.runs, stores.events, None)
    memory = MemoryService(stores.memories, build_embedder(settings), settings)
    registry = build_registry()
    executor = ToolExecutor(registry, stores.invocations, bus)
    approvals = ApprovalService(stores.approvals)
    deps = GraphDeps(settings=settings, model=build_chat_model(settings), registry=registry,
                     executor=executor, bus=bus, runs=stores.runs, approvals=approvals,
                     memory=memory, checkpointer=MemorySaver())
    runtime = AgentRuntime(deps, build_graph(deps), settings, approvals)

    semaphore = asyncio.Semaphore(concurrency)
    latencies: list[float] = []
    failures = 0

    async def one() -> None:
        nonlocal failures
        async with semaphore:
            started = time.perf_counter()
            record = await runtime.run_sync(1, None, query)
            latencies.append((time.perf_counter() - started) * 1000)
            if record.status != "SUCCEEDED":
                failures += 1

    total = concurrency * rounds
    started = time.perf_counter()
    await asyncio.gather(*(one() for _ in range(total)))
    elapsed = time.perf_counter() - started

    return {
        "requests": total,
        "concurrency": concurrency,
        "success": total - failures,
        "failures": failures,
        "throughput_runs_per_s": round(total / elapsed, 2),
        "p50_ms": round(_percentile(latencies, 0.50), 1),
        "p95_ms": round(_percentile(latencies, 0.95), 1),
        "p99_ms": round(_percentile(latencies, 0.99), 1),
        "mean_ms": round(statistics.fmean(latencies), 1),
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--concurrency", type=int, default=20)
    parser.add_argument("--rounds", type=int, default=5)
    parser.add_argument("--query", default="排查一下资产和漏洞")
    args = parser.parse_args()
    print(asyncio.run(run(args.concurrency, args.rounds, args.query)))


if __name__ == "__main__":
    main()
