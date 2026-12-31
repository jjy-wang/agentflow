"""PG + Redis 集成测试：没有中间件时自动跳过，不拖累默认 CI。

开关：AGENTFLOW_TEST_PG=1，并保证 docker-compose 的 PG/Redis 已启动。
"""

from __future__ import annotations

import os

import pytest

from agentflow.config import Settings
from agentflow.events import EventBus
from agentflow.storage import build_stores

pytestmark = pytest.mark.skipif(
    os.getenv("AGENTFLOW_TEST_PG") != "1",
    reason="需要 PG(pgvector) 与 Redis，设置 AGENTFLOW_TEST_PG=1 后运行",
)


async def test_pg_store_roundtrip():
    settings = Settings(store="pg", embedding_dim=8)
    stores = await build_stores(settings)
    try:
        await stores.runs.create("run-pg-1", 1, None, "查询资产", "mock")
        seq_a = await stores.runs.next_event_seq("run-pg-1")
        seq_b = await stores.runs.next_event_seq("run-pg-1")
        assert (seq_a, seq_b) == (1, 2)

        await stores.events.append("run-pg-1", seq_a, "run.started", {"a": 1})
        events = await stores.events.list_after("run-pg-1", 0)
        assert events[0]["seq"] == 1

        written = await stores.memories.upsert(1, None, "PG 记忆", [0.1] * 8, 1.0)
        assert written is True
        again = await stores.memories.upsert(1, None, "PG 记忆", [0.1] * 8, 1.0)
        assert again is False

        rows = await stores.memories.vector_search(1, [0.1] * 8, 5)
        assert rows and rows[0]["similarity"] > 0.99
    finally:
        await stores.close()


async def test_redis_hot_cache_replay():
    from redis.asyncio import from_url

    settings = Settings(store="pg")
    client = from_url(settings.redis_url, decode_responses=True)
    await client.ping()
    stores = await build_stores(settings)
    try:
        bus = EventBus(stores.runs, stores.events, client)
        await stores.runs.create("run-redis-1", 1, None, "查询", "mock")
        await bus.emit("run-redis-1", "step.started", {"step": 1})
        hot = await bus.replay("run-redis-1", 0)
        assert hot and hot[0]["seq"] == 1
    finally:
        await client.aclose()
        await stores.close()
