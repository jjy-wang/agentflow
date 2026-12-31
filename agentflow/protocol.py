"""输出协议守卫：把"模型吐坏格式"变成可自愈的一步，而不是整个 run 判死。

协议：assistant 输出要么纯文本最终答复，要么一个/多个 tool_calls，
且每个 tool_call 的 arguments 必须是合法 JSON 对象。
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from typing import Any

from langchain_core.messages import AIMessage

_FENCE = re.compile(r"```(?:json)?\s*(.*?)```", re.S)


@dataclass
class ToolCall:
    id: str
    name: str
    args: dict[str, Any]


@dataclass
class ParsedOutput:
    text: str | None = None
    tool_calls: list[ToolCall] = field(default_factory=list)
    error: str | None = None


def parse_output(message: AIMessage) -> ParsedOutput:
    # 1) 原生 tool_calls（LangChain 已解析成 dict）
    if message.tool_calls:
        calls: list[ToolCall] = []
        for index, call in enumerate(message.tool_calls):
            name = call.get("name")
            if not isinstance(name, str) or not name:
                return ParsedOutput(error="tool_calls 中的 name 缺失或不是字符串")
            args = call.get("args")
            if isinstance(args, str):
                try:
                    args = json.loads(args)
                except json.JSONDecodeError as exc:
                    return ParsedOutput(
                        error=f"tool_call <{name}> 的 arguments 不是合法 JSON（{exc.msg}）"
                    )
            if not isinstance(args, dict):
                return ParsedOutput(error=f"tool_call <{name}> 的 arguments 必须是 JSON 对象")
            calls.append(ToolCall(id=call.get("id") or f"call_{index + 1}", name=name, args=args))
        return ParsedOutput(tool_calls=calls)

    text = message.content if isinstance(message.content, str) else str(message.content or "")
    # 2) 文本里塞了 JSON 协议块：能解析就用，解析不了就是协议违规
    if '"tool_calls"' in text:
        payload = _extract_json(text)
        if payload is None:
            return ParsedOutput(
                text=text,
                error="检测到 tool_calls 结构但不是合法 JSON（常见于输出被截断）",
            )
        raw_calls = payload.get("tool_calls")
        if not isinstance(raw_calls, list) or not raw_calls:
            return ParsedOutput(text=text, error="tool_calls 必须是非空数组")
        calls = []
        for index, raw in enumerate(raw_calls):
            if not isinstance(raw, dict):
                return ParsedOutput(text=text, error="tool_calls 元素必须是对象")
            name = raw.get("name") or (raw.get("function") or {}).get("name")
            if not isinstance(name, str) or not name:
                return ParsedOutput(text=text, error="tool_calls 缺少 name")
            args = raw.get("arguments", raw.get("args", {}))
            if isinstance(args, str):
                try:
                    args = json.loads(args)
                except json.JSONDecodeError as exc:
                    return ParsedOutput(text=text,
                                        error=f"tool_call <{name}> 的 arguments 不是合法 JSON（{exc.msg}）")
            if not isinstance(args, dict):
                return ParsedOutput(text=text, error=f"tool_call <{name}> 的 arguments 必须是 JSON 对象")
            calls.append(ToolCall(id=raw.get("id") or f"call_{index + 1}", name=name, args=args))
        return ParsedOutput(text=text, tool_calls=calls)

    return ParsedOutput(text=text)


def _extract_json(text: str) -> dict | None:
    fenced = _FENCE.search(text)
    candidates = [fenced.group(1)] if fenced else []
    start = text.find("{")
    end = text.rfind("}")
    if start != -1 and end > start:
        candidates.append(text[start:end + 1])
    for candidate in candidates:
        try:
            parsed = json.loads(candidate)
        except json.JSONDecodeError:
            continue
        if isinstance(parsed, dict):
            return parsed
    return None


def repair_message(error: str) -> str:
    """回灌给模型的协议说明：只说规则，不带业务内容，避免污染上下文。"""
    return (
        "【输出协议校验失败】上一次输出不符合协议：" + error + "。\n"
        "请重新输出，且只允许两种形式：\n"
        "1) 纯文本最终答复；\n"
        "2) tool_calls 数组，每个元素形如 "
        '{"name": "工具名", "arguments": {"参数": "值"}}，arguments 必须是完整合法的 JSON 对象。\n'
        "不要输出解释、Markdown 代码块以外的内容。"
    )
