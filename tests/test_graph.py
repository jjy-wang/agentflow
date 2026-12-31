from conftest import make_harness

from agentflow.llm.models import MockChatModel
from agentflow.protocol import ToolCall


def _seqs(events: list[dict]) -> list[int]:
    return [event["seq"] for event in events]


async def test_multi_tool_round_runs_and_emits_ordered_events(harness):
    record = await harness.run("排查一下资产和漏洞")
    assert record.status == "SUCCEEDED"

    events = await harness.events(record.id)
    seqs = _seqs(events)
    assert seqs == sorted(seqs) and len(seqs) == len(set(seqs))
    assert events[0]["type"] == "run.started"
    assert events[-1]["type"] == "run.finished"

    calls = [event for event in events if event["type"] == "tool.call"]
    assert [call["payload"]["tool"] for call in calls] == ["asset_search", "vuln_search"]
    assert len([e for e in events if e["type"] == "tool.result"]) == 2
    assert any(e["type"] == "llm.delta" for e in events)


async def test_tool_error_is_fed_back_instead_of_failing_run():
    from langchain_core.messages import AIMessage

    model = MockChatModel(responses=[
        AIMessage(content="", tool_calls=[
            {"name": "asset_detail", "args": {"asset_id": "asset-999"}, "id": "call_x"}]),
        AIMessage(content="该资产不存在，已停止后续操作。"),
    ])
    harness = await make_harness(model=model)
    record = await harness.run("查一下 asset-999")

    assert record.status == "SUCCEEDED"
    results = [e for e in await harness.events(record.id) if e["type"] == "tool.result"]
    assert results[0]["payload"]["ok"] is False
    assert results[0]["payload"]["code"] == "TOOL_ERROR"


async def test_repeated_identical_tool_call_is_stopped():
    from langchain_core.messages import AIMessage

    repeated = AIMessage(content="", tool_calls=[
        {"name": "asset_search", "args": {"query": "10.0.0.1"}, "id": "call_same"}])
    harness = await make_harness(model=MockChatModel(responses=[repeated]))
    record = await harness.run("查 10.0.0.1")

    assert record.status == "FAILED"
    assert record.error_code == "REPEAT_CALL"


async def test_max_steps_gate_terminates_run():
    from langchain_core.messages import AIMessage

    script = [
        AIMessage(content="", tool_calls=[
            {"name": "asset_search", "args": {"query": "a"}, "id": "call_a"}]),
        AIMessage(content="", tool_calls=[
            {"name": "vuln_search", "args": {"keyword": "b"}, "id": "call_b"}]),
    ]
    harness = await make_harness(model=MockChatModel(responses=script), max_steps=2)
    record = await harness.run("一直查")

    assert record.status == "FAILED"
    assert record.error_code == "MAX_STEPS"


async def test_executor_is_idempotent_per_tool_call_id(harness):
    run_id = await harness.runtime.create(1, None, "删除资产")
    from agentflow.tools import ToolContext

    ctx = ToolContext(run_id=run_id, tenant_id=1, session_id=None, memory=harness.memory)
    call = ToolCall(id="call_del", name="asset_delete", args={"asset_id": "asset-002"})

    first = await harness.executor.execute(run_id, [call], ctx)
    second = await harness.executor.execute(run_id, [call], ctx)

    assert '"deleted": 1' in first[0].payload
    assert second[0].cached is True
    assert '"deleted": 1' in second[0].payload  # 命中首次结果，未重复产生副作用
