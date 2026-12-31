"""Prompt 拼装：稳定前缀 + 动态段。

前缀只包含"角色说明 + 按名称排序的工具 schema"，与用户记忆、计划、时间无关，
因此同一工具集下前缀字节级稳定，供应商的前缀缓存才有命中可能；
指纹只覆盖稳定前缀，动态内容变化不会让指纹漂移。
"""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from typing import Iterable, Sequence

ROLE = """你是 AgentFlow 的企业级执行助手，负责资产与漏洞场景的查询、分析与操作。
规则：
1. 需要外部数据时必须调用工具，不要编造资产、漏洞、报告的字段与数值。
2. 同一轮可以并行调用多个互不依赖的工具；有依赖时等前一个结果再调。
3. 高风险操作（如删除资产）会进入人工审批，被驳回时停止该操作并说明原因。
4. 信息足够时直接给出结论，不要为了"看起来更努力"重复调用工具。
"""


def stable_prefix(tools: Sequence) -> str:
    parts = [ROLE.strip(), "## 可用工具（按名称排序，顺序固定）"]
    for spec in sorted(tools, key=lambda item: item.name):
        parts.append(spec.render())
    return "\n\n".join(parts)


def prefix_fingerprint(prefix: str) -> str:
    return hashlib.sha256(prefix.encode("utf-8")).hexdigest()[:16]


def render_memory(items: Iterable) -> str:
    lines = [f"- (相似度 {item.similarity:.2f}) {item.content}" for item in items]
    if not lines:
        return ""
    return "【长期记忆·自动召回】\n" + "\n".join(lines)


def render_plan(plan: list[str] | None) -> str:
    if not plan:
        return ""
    lines = [f"{index + 1}. {step}" for index, step in enumerate(plan)]
    return "【已确认的执行计划】\n" + "\n".join(lines)


def render_time(now: datetime | None = None) -> str:
    moment = now or datetime.now(timezone.utc)
    return f"【当前时间】{moment.astimezone(timezone.utc).isoformat(timespec='seconds')}"


def build_system_prompt(tools: Sequence, memory: str = "", plan: list[str] | None = None,
                        now: datetime | None = None) -> tuple[str, str]:
    """返回 (system_prompt, prefix_fingerprint)。动态段一律追加在稳定前缀之后。"""
    prefix = stable_prefix(tools)
    fingerprint = prefix_fingerprint(prefix)
    dynamic = [block for block in (memory, render_plan(plan), render_time(now)) if block]
    return "\n\n".join([prefix, *dynamic]), fingerprint


def tool_schema_snapshot(tools: Sequence) -> str:
    """只用于调试与指纹校验：与 stable_prefix 使用同一排序口径。"""
    return json.dumps(
        [json.loads(spec.render()) for spec in sorted(tools, key=lambda item: item.name)],
        ensure_ascii=False, sort_keys=True,
    )
