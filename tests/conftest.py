from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import pytest
from langgraph.checkpoint.memory import MemorySaver

from agentflow.agent.graph import GraphDeps, build_graph
from agentflow.agent.runtime import AgentRuntime
from agentflow.approval import ApprovalService
from agentflow.config import Settings
from agentflow.events import EventBus
from agentflow.llm import build_chat_model, build_embedder
from agentflow.llm.models import MockChatModel
from agentflow.memory.service import MemoryService
from agentflow.storage import Stores, build_stores
from agentflow.tools import ToolExecutor, build_registry, reset_demo_data


@dataclass
class Harness:
    settings: Settings
    stores: Stores
    bus: EventBus
    memory: MemoryService
    registry: Any
    model: Any
    executor: ToolExecutor
    approvals: ApprovalService
    runtime: AgentRuntime

    async def events(self, run_id: str) -> list[dict]:
        return await self.stores.events.list_after(run_id, 0)

    async def event_types(self, run_id: str) -> list[str]:
        return [event["type"] for event in await self.events(run_id)]

    async def run(self, query: str, tenant: int = 1):
        return await self.runtime.run_sync(tenant, None, query)


async def make_harness(model: Any = None, **overrides: Any) -> Harness:
    settings = Settings(store="local", redis_url=None, **overrides)
    stores = await build_stores(settings)
    bus = EventBus(stores.runs, stores.events, None)
    memory = MemoryService(stores.memories, build_embedder(settings), settings)
    registry = build_registry()
    chat_model = model or build_chat_model(settings)
    executor = ToolExecutor(registry, stores.invocations, bus,
                            max_concurrency=settings.tool_max_concurrency,
                            timeout_s=settings.tool_timeout_s)
    approvals = ApprovalService(stores.approvals, settings.approval_timeout_minutes)
    deps = GraphDeps(settings=settings, model=chat_model, registry=registry, executor=executor,
                     bus=bus, runs=stores.runs, approvals=approvals, memory=memory,
                     checkpointer=MemorySaver())
    runtime = AgentRuntime(deps, build_graph(deps), settings, approvals)
    return Harness(settings, stores, bus, memory, registry, chat_model, executor,
                   approvals, runtime)


@pytest.fixture(autouse=True)
def _clean_demo_data():
    reset_demo_data()
    yield
    reset_demo_data()


@pytest.fixture
async def harness() -> Harness:
    return await make_harness()


__all__ = ["Harness", "make_harness", "MockChatModel"]
