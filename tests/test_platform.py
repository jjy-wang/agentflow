import asyncio
import time
from datetime import timedelta

import pytest
from conftest import make_harness
from fastapi.testclient import TestClient
from langchain_core.messages import AIMessageChunk, HumanMessage

from agentflow.agent.graph import _call_model
from agentflow.api.app import create_app
from agentflow.config import Settings
from agentflow.platform import IdempotencyStore, Metrics, QuotaLimiter
from agentflow.storage.base import utcnow
from agentflow.tools import reset_demo_data

API_KEY = {"X-Api-Key": "demo-key-123456"}


@pytest.fixture
def client():
    reset_demo_data()
    app = create_app(Settings(store="local", redis_url=None))
    with TestClient(app) as test_client:
        yield test_client
    reset_demo_data()


@pytest.fixture
def limited_client():
    reset_demo_data()
    app = create_app(Settings(store="local", redis_url=None, quota_per_minute=1))
    with TestClient(app) as test_client:
        yield test_client
    reset_demo_data()


# ---------------- 指标 ----------------

def test_metrics_render_prometheus_text():
    metrics = Metrics()
    metrics.inc("agentflow_runs_total", {"status": "SUCCEEDED"})
    metrics.observe("agentflow_run_duration_seconds", 0.12)
    body = metrics.render()

    assert "# TYPE agentflow_runs_total counter" in body
    assert 'agentflow_runs_total{status="SUCCEEDED"} 1' in body
    assert "agentflow_run_duration_seconds_bucket" in body
    assert "agentflow_run_duration_seconds_count 1" in body


def test_metrics_endpoint_after_run(client):
    client.post("/v1/agent/runs", json={"query": "查一下 10.0.0.1"}, headers=API_KEY)
    body = client.get("/metrics").text
    assert 'agentflow_runs_total{status="SUCCEEDED"}' in body
    assert "agentflow_tool_calls_total" in body
    assert "agentflow_llm_ttft_seconds" in body


def test_readyz_reports_components(client):
    body = client.get("/readyz").json()
    assert body["status"] == "ready" and body["store"] is True


# ---------------- 限流 ----------------

async def test_quota_blocks_after_capacity():
    limiter = QuotaLimiter(redis=None, per_minute=2)
    assert (await limiter.acquire(1))[0] is True
    assert (await limiter.acquire(1))[0] is True
    allowed, retry_after = await limiter.acquire(1)
    assert allowed is False and retry_after > 0


async def test_quota_is_per_tenant():
    limiter = QuotaLimiter(redis=None, per_minute=1)
    assert (await limiter.acquire(1))[0] is True
    assert (await limiter.acquire(2))[0] is True


async def test_quota_refills():
    limiter = QuotaLimiter(redis=None, per_minute=60)  # 容量 60，速率 1 token/s
    for _ in range(60):
        assert (await limiter.acquire(1))[0] is True
    allowed, retry_after = await limiter.acquire(1)
    assert allowed is False and retry_after > 0

    # 把时间戳拨回 2 秒前，模拟自然补充 2 个 token
    limiter._local[1] = (0.0, time.monotonic() - 2)
    assert (await limiter.acquire(1))[0] is True


def test_quota_returns_429(limited_client):
    first = limited_client.post("/v1/agent/runs", json={"query": "查一下"}, headers=API_KEY)
    assert first.status_code == 200
    second = limited_client.post("/v1/agent/runs", json={"query": "查一下"}, headers=API_KEY)
    assert second.status_code == 429 and second.headers.get("Retry-After")


# ---------------- HTTP 幂等 ----------------

async def test_idempotency_store_states():
    store = IdempotencyStore(ttl_seconds=60)
    assert await store.begin(1, "k1", "run-a") == ("new", "run-a")
    assert await store.begin(1, "k1", "run-b") == ("exists", "run-a")
    assert await store.begin(2, "k1", "run-c") == ("new", "run-c")  # 租户隔离
    await store.release(1, "k1")
    assert await store.begin(1, "k1", "run-d") == ("new", "run-d")


def test_idempotency_key_replays_same_run(client):
    headers = {**API_KEY, "Idempotency-Key": "req-1"}
    first = client.post("/v1/agent/runs", json={"query": "查一下 10.0.0.1"}, headers=headers)
    second = client.post("/v1/agent/runs", json={"query": "查一下 10.0.0.1"}, headers=headers)

    assert first.status_code == second.status_code == 200
    assert first.json()["run_id"] == second.json()["run_id"]
    assert second.headers.get("Idempotent-Replayed") == "true"


# ---------------- 取消传播 ----------------

async def test_cancel_background_run():
    harness = await make_harness()
    harness.model.delay_ms = 150
    run_id = await harness.runtime.start_background(1, None, "查一下 10.0.0.1")
    await asyncio.sleep(0.2)

    result = await harness.runtime.cancel(run_id)
    assert result in {"CANCELING", "CANCELED"}

    deadline = time.monotonic() + 3
    while time.monotonic() < deadline:
        record = await harness.runtime.get(run_id)
        if record.status == "CANCELED":
            break
        await asyncio.sleep(0.05)
    assert record.status == "CANCELED"
    assert "run.canceled" in await harness.event_types(run_id)


def test_cancel_endpoint_rejects_finished_run(client):
    run = client.post("/v1/agent/runs", json={"query": "查一下 10.0.0.1"},
                      headers=API_KEY).json()
    body = client.post(f"/v1/agent/runs/{run['run_id']}/cancel", headers=API_KEY).json()
    assert body["cancel"] == "NOT_CANCELABLE"


# ---------------- 跨租户越权 ----------------

def test_cross_tenant_access_is_404():
    reset_demo_data()
    app = create_app(Settings(store="local", redis_url=None,
                              api_keys="key-a:1,key-b:2"))
    with TestClient(app) as test_client:
        created = test_client.post("/v1/agent/runs", json={"query": "帮我删除 asset-001"},
                                   headers={"X-Api-Key": "key-a"}).json()
        run_id = created["run_id"]
        other = {"X-Api-Key": "key-b"}

        assert test_client.get(f"/v1/agent/runs/{run_id}", headers=other).status_code == 404
        assert test_client.get(f"/v1/agent/runs/{run_id}/events",
                               headers=other).status_code == 404
        assert test_client.get(f"/v1/agent/runs/{run_id}/approval",
                               headers=other).status_code == 404
        assert test_client.post(f"/v1/agent/runs/{run_id}/cancel",
                                headers=other).status_code == 404
    reset_demo_data()


# ---------------- 审批超时收敛 ----------------

async def test_approval_timeout_is_reconciled():
    harness = await make_harness(approval_timeout_minutes=1)
    record = await harness.run("帮我删除 asset-001")
    approval = await harness.stores.approvals.get_by_run(record.id)

    # 模拟已挂起 2 分钟
    harness.stores.approvals._rows[approval.id]["created_at"] = utcnow() - timedelta(minutes=2)

    expired = await harness.runtime.expire_approvals()
    assert expired == 1

    final = await harness.runtime.get(record.id)
    assert final.status == "TIMEOUT" and final.error_code == "APPROVAL_TIMEOUT"
    types = await harness.event_types(record.id)
    assert "run.failed" in types
    assert (await harness.stores.approvals.get(approval.id)).status == "EXPIRED"


# ---------------- 真实 usage 优先 ----------------

class _UsageModel:
    def astream(self, messages):  # noqa: ANN001
        async def gen():
            yield AIMessageChunk(content="hi", usage_metadata={
                "input_tokens": 11, "output_tokens": 7, "total_tokens": 18})
        return gen()


async def test_usage_metadata_overrides_estimate(harness):
    from types import SimpleNamespace

    run_id = await harness.runtime.create(1, None, "usage")
    deps = SimpleNamespace(bus=harness.bus, model=_UsageModel(), metrics=None)

    _, prompt_tokens, completion_tokens = await _call_model(
        deps, run_id, [HumanMessage(content="很长的问题" * 50)], 1, 5.0)

    assert (prompt_tokens, completion_tokens) == (11, 7)
