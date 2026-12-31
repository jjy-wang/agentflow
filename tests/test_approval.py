import asyncio
import time

import pytest
from conftest import make_harness

from agentflow.approval import ApprovalConflict


async def _wait_status(harness, run_id: str, expected: str, timeout: float = 5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        record = await harness.runtime.get(run_id)
        if record.status == expected:
            return record
        await asyncio.sleep(0.05)
    record = await harness.runtime.get(run_id)
    raise AssertionError(f"状态未在 {timeout}s 内变为 {expected}，当前 {record.status}")


async def test_high_risk_tool_suspends_without_side_effect(harness):
    record = await harness.run("帮我删除 asset-001")

    assert record.status == "WAITING_APPROVAL"
    types = await harness.event_types(record.id)
    assert "run.waiting_approval" in types
    assert "tool.call" not in types  # 挂起期间没有执行任何工具

    approval = await harness.stores.approvals.get_by_run(record.id)
    assert approval is not None and approval.status == "PENDING"
    assert approval.tool_name == "asset_delete"


async def test_approve_resumes_and_executes_tool_exactly_once(harness):
    record = await harness.run("帮我删除 asset-001")
    approval = await harness.stores.approvals.get_by_run(record.id)

    run_id, status = await harness.runtime.decide(approval.id, True, "alice")
    assert run_id == record.id and status == "APPROVED"

    final = await _wait_status(harness, record.id, "SUCCEEDED")
    assert "asset-001" in (final.state_json.get("answer") or "")

    results = [event for event in await harness.events(record.id)
               if event["type"] == "tool.result"]
    assert len(results) == 1 and results[0]["payload"]["ok"] is True
    answer = final.state_json.get("answer") or ""
    assert '"deleted": 1' in answer and '"idempotent": false' in answer


async def test_duplicate_approval_is_rejected(harness):
    record = await harness.run("帮我删除 asset-001")
    approval = await harness.stores.approvals.get_by_run(record.id)

    await harness.runtime.decide(approval.id, True, "alice")
    await _wait_status(harness, record.id, "SUCCEEDED")

    with pytest.raises(ApprovalConflict):
        await harness.runtime.decide(approval.id, True, "bob")


async def test_reject_cancels_run_without_executing_tool(harness):
    record = await harness.run("帮我删除 asset-001")
    approval = await harness.stores.approvals.get_by_run(record.id)

    await harness.runtime.decide(approval.id, False, "bob")
    final = await _wait_status(harness, record.id, "CANCELED")

    assert final.error_code == "APPROVAL_REJECTED"
    types = await harness.event_types(record.id)
    assert "run.rejected" in types
    assert "tool.call" not in types


async def test_paused_time_does_not_consume_wall_clock_budget():
    harness = await make_harness(max_wall_clock_ms=300)
    record = await harness.run("帮我删除 asset-001")
    approval = await harness.stores.approvals.get_by_run(record.id)

    await asyncio.sleep(0.5)  # 挂起远超墙钟预算
    await harness.runtime.decide(approval.id, True, "alice")

    final = await _wait_status(harness, record.id, "SUCCEEDED")
    assert final.error_code is None


async def test_approval_row_is_reused_for_same_run_step(harness):
    record = await harness.run("帮我删除 asset-001")
    approval = await harness.stores.approvals.get_by_run(record.id)

    again, created = await harness.approvals.request(record.id, approval.step_index,
                                                     "asset_delete", {"asset_id": "asset-001"})
    assert created is False and again.id == approval.id
