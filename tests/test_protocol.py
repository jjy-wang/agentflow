import pytest
from langchain_core.messages import AIMessage

from agentflow.llm.models import MockChatModel
from agentflow.protocol import parse_output, repair_message


def test_native_tool_calls_are_accepted():
    message = AIMessage(content="", tool_calls=[
        {"name": "asset_search", "args": {"query": "10.0.0.1"}, "id": "call_1"}])
    parsed = parse_output(message)
    assert parsed.error is None
    assert parsed.tool_calls[0].name == "asset_search"
    assert parsed.tool_calls[0].args == {"query": "10.0.0.1"}


def test_plain_text_is_final_answer():
    parsed = parse_output(AIMessage(content="已完成分析"))
    assert parsed.error is None and parsed.text == "已完成分析" and not parsed.tool_calls


def test_malformed_json_in_content_is_protocol_error():
    broken = '{"tool_calls": [{"name": "asset_search", "arguments": {"query": "x"'
    parsed = parse_output(AIMessage(content=broken))
    assert parsed.error and "JSON" in parsed.error


def test_fenced_json_tool_calls_are_parsed():
    body = '```json\n{"tool_calls": [{"name": "vuln_search", "arguments": {"keyword": "高危"}}]}\n```'
    parsed = parse_output(AIMessage(content=body))
    assert parsed.error is None
    assert parsed.tool_calls[0].args == {"keyword": "高危"}


def test_tool_call_without_name_is_rejected():
    parsed = parse_output(AIMessage(content='{"tool_calls": [{"arguments": {}}]}'))
    assert parsed.error and "name" in parsed.error


def test_repair_message_explains_protocol():
    text = repair_message("arguments 不是合法 JSON")
    assert "输出协议校验失败" in text and "arguments" in text


async def test_graph_repairs_protocol_once():
    from conftest import make_harness

    broken = AIMessage(content='{"tool_calls": [{"name": "asset_search", "arguments": {"query"')
    fixed = AIMessage(content="已按协议重新输出，无需工具。")
    harness = await make_harness(model=MockChatModel(responses=[broken, fixed]))
    record = await harness.run("查一下资产")

    assert record.status == "SUCCEEDED"
    types = await harness.event_types(record.id)
    assert types.count("step.started") >= 2
    retries = [event for event in await harness.events(record.id)
               if event["type"] == "step.started"
               and event["payload"].get("kind") == "PROTOCOL_RETRY"]
    assert len(retries) == 1


async def test_graph_fails_after_protocol_retries_exhausted():
    from conftest import make_harness

    broken = AIMessage(content='{"tool_calls": [{"name": "asset_search", "arguments": ')
    harness = await make_harness(model=MockChatModel(responses=[broken]))
    record = await harness.run("查一下资产")

    assert record.status == "FAILED"
    assert record.error_code == "PROTOCOL_INVALID"
    assert "protocol.invalid" in await harness.event_types(record.id)


@pytest.mark.parametrize("content", ["", "好的"])
def test_empty_or_plain_output_never_raises(content):
    assert parse_output(AIMessage(content=content)).error is None
