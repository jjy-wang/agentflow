from agentflow.agent.prompts import (
    build_system_prompt,
    prefix_fingerprint,
    render_memory,
    stable_prefix,
    tool_schema_snapshot,
)
from agentflow.storage.base import MemoryItem
from agentflow.tools import build_registry


def _memory() -> str:
    return render_memory([MemoryItem(1, "用户偏好：先看高危漏洞", 0.91, 0.9)])


def test_prefix_is_stable_across_dynamic_sections():
    tools = build_registry().specs()
    prefix = stable_prefix(tools)
    with_memory, fingerprint_a = build_system_prompt(tools, memory=_memory())
    without_memory, fingerprint_b = build_system_prompt(tools, memory="")

    assert fingerprint_a == fingerprint_b
    assert with_memory.startswith(prefix) and without_memory.startswith(prefix)
    # 动态段一定在稳定前缀之后，不能插到前面
    assert "【长期记忆·自动召回】" in with_memory
    assert with_memory.index("【长期记忆·自动召回】") > len(prefix) - 1


def test_prefix_ignores_tool_registration_order():
    specs = build_registry().specs()
    shuffled = list(reversed(specs))
    assert stable_prefix(specs) == stable_prefix(shuffled)
    assert tool_schema_snapshot(specs) == tool_schema_snapshot(shuffled)


def test_different_tools_produce_different_fingerprint():
    specs = build_registry().specs()
    assert prefix_fingerprint(stable_prefix(specs)) != \
        prefix_fingerprint(stable_prefix(specs[:3]))


def test_plan_block_is_dynamic_and_appended_last():
    tools = build_registry().specs()
    prompt, _ = build_system_prompt(tools, plan=["先查资产", "再查漏洞"])
    assert "【已确认的执行计划】" in prompt
    assert prompt.index("【已确认的执行计划】") > prompt.index("## 可用工具")
    assert "【当前时间】" in prompt
