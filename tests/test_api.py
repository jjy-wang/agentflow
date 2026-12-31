import time

import pytest
from fastapi.testclient import TestClient

from agentflow.api.app import create_app
from agentflow.config import Settings
from agentflow.tools import reset_demo_data

API_KEY = {"X-Api-Key": "demo-key-123456"}


@pytest.fixture
def client():
    reset_demo_data()
    app = create_app(Settings(store="local", redis_url=None))
    with TestClient(app) as test_client:
        yield test_client
    reset_demo_data()


def _sse_seqs(body: str) -> list[int]:
    return [int(line.split(": ", 1)[1]) for line in body.splitlines() if line.startswith("id: ")]


def test_requires_api_key(client):
    assert client.post("/v1/agent/runs", json={"query": "hi"}).status_code == 401


def test_sync_run_returns_answer(client):
    response = client.post("/v1/agent/runs", json={"query": "查一下 10.0.0.1"}, headers=API_KEY)
    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "SUCCEEDED"
    assert body["tool_calls"] >= 1
    assert body["answer"]


def test_health_and_tools(client):
    assert client.get("/healthz").json()["status"] == "ok"
    tools = client.get("/v1/agent/tools", headers=API_KEY).json()
    assert {tool["name"] for tool in tools} >= {"asset_delete", "memory_recall"}


def test_event_replay_respects_last_event_id(client):
    run = client.post("/v1/agent/runs", json={"query": "查一下 10.0.0.1"},
                      headers=API_KEY).json()

    full = client.get(f"/v1/agent/runs/{run['run_id']}/events", headers=API_KEY)
    seqs = _sse_seqs(full.text)
    assert seqs and seqs == sorted(seqs)

    tail = client.get(f"/v1/agent/runs/{run['run_id']}/events",
                      headers={**API_KEY, "Last-Event-ID": "5"})
    tail_seqs = _sse_seqs(tail.text)
    assert all(seq > 5 for seq in tail_seqs)
    assert tail_seqs == [seq for seq in seqs if seq > 5]


def test_approval_flow_over_http(client):
    run = client.post("/v1/agent/runs", json={"query": "帮我删除 asset-001"},
                      headers=API_KEY).json()
    assert run["status"] == "WAITING_APPROVAL"
    assert run["approval_id"]

    pending = client.get("/v1/agent/approvals", headers=API_KEY).json()
    assert any(item["approval_id"] == run["approval_id"] for item in pending)

    approved = client.post(f"/v1/agent/approvals/{run['approval_id']}/approve",
                           json={"by": "alice"}, headers=API_KEY)
    assert approved.status_code == 200

    deadline = time.monotonic() + 5
    body = {}
    while time.monotonic() < deadline:
        body = client.get(f"/v1/agent/runs/{run['run_id']}", headers=API_KEY).json()
        if body["status"] == "SUCCEEDED":
            break
        time.sleep(0.05)
    assert body["status"] == "SUCCEEDED"

    again = client.post(f"/v1/agent/approvals/{run['approval_id']}/approve",
                        json={"by": "bob"}, headers=API_KEY)
    assert again.status_code == 409


def test_unknown_run_returns_404(client):
    assert client.get("/v1/agent/runs/nope", headers=API_KEY).status_code == 404


def test_empty_query_is_rejected(client):
    assert client.post("/v1/agent/runs", json={"query": "   "}, headers=API_KEY).status_code == 400
