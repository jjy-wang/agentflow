import asyncio

from langchain_core.messages import AIMessage, HumanMessage, SystemMessage, ToolMessage

from agentflow.agent.context import fit_history
from agentflow.query import normalize_query


def test_normalize_strips_zero_width_and_collapses_space():
    assert normalize_query("查询\u200b 10.0.0.1\n\n\n\n资产") == "查询 10.0.0.1\n\n资产"


def test_normalize_truncates_by_code_point():
    assert len(normalize_query("资产" * 100, max_chars=10)) == 10


def _rounds(count: int) -> list:
    messages: list = [SystemMessage(content="系统提示")]
    for index in range(count):
        messages.append(HumanMessage(content=f"第 {index} 轮问题 " * 20))
        messages.append(AIMessage(content=f"第 {index} 轮回答 " * 40))
    return messages


def test_fit_history_keeps_system_and_latest_message():
    messages = _rounds(12)
    fitted, dropped, compressed = fit_history(messages, budget_tokens=150)

    assert compressed and dropped > 0
    assert fitted[0].type == "system"
    assert len(fitted) < len(messages)
    assert fitted[-1].content == messages[-1].content
    assert any("【上下文压缩】" in str(message.content) for message in fitted)


def test_fit_history_does_not_start_with_orphan_tool_message():
    messages: list = [SystemMessage(content="系统")]
    for index in range(6):
        messages.append(AIMessage(content="", tool_calls=[
            {"name": "asset_search", "args": {"query": str(index)}, "id": f"c{index}"}]))
        messages.append(ToolMessage(content="工具结果 " * 200, tool_call_id=f"c{index}"))
    fitted, _, _ = fit_history(messages, budget_tokens=200)
    body = fitted[1:]  # 跳过 system 与压缩提示
    assert body
    assert not isinstance(body[0], ToolMessage)


def test_fit_history_noop_when_within_budget():
    messages = [SystemMessage(content="系统"), ToolMessage(content="短", tool_call_id="c1")]
    fitted, dropped, compressed = fit_history(messages, budget_tokens=1000)
    assert fitted == messages and dropped == 0 and compressed is False


async def test_event_follow_stops_at_terminal_event(harness):
    run_id = await harness.runtime.create(1, None, "events")
    await harness.bus.emit(run_id, "run.started", {"a": 1})
    await harness.bus.emit(run_id, "run.finished", {"answer": "ok"})

    events = [event async for event in harness.bus.follow(run_id, 0)]

    assert [event["type"] for event in events] == ["run.started", "run.finished"]
    assert events[0]["seq"] == 1 and events[1]["seq"] == 2


async def test_event_replay_from_offset(harness):
    run_id = await harness.runtime.create(1, None, "events")
    for index in range(4):
        await harness.bus.emit(run_id, "step.started", {"index": index})

    tail = await harness.bus.replay(run_id, 2)

    assert [event["seq"] for event in tail] == [3, 4]


async def test_follow_returns_immediately_when_already_finished(harness):
    run_id = await harness.runtime.create(1, None, "events")
    await harness.bus.emit(run_id, "run.failed", {"code": "X"})

    events = await asyncio.wait_for(
        _collect(harness.bus.follow(run_id, 0)), timeout=3)

    assert [event["type"] for event in events] == ["run.failed"]


async def _collect(iterator) -> list:
    return [event async for event in iterator]
