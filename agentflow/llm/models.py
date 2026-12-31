"""模型工厂与离线 mock 模型。

Mock 模型让整条链路（工具调用、审批、SSE、断线回放）在无 API Key、
无外网的情况下可复现——测试与演示都基于它，不是"假数据填充"。
"""

from __future__ import annotations

import asyncio
import json
from typing import Any, AsyncIterator, Iterator, Sequence

from langchain_core.callbacks import AsyncCallbackManagerForLLMRun, CallbackManagerForLLMRun
from langchain_core.language_models.chat_models import BaseChatModel
from langchain_core.messages import (
    AIMessage,
    AIMessageChunk,
    BaseMessage,
    HumanMessage,
    ToolMessage,
)
from langchain_core.outputs import ChatGeneration, ChatGenerationChunk, ChatResult
from pydantic import Field, PrivateAttr


def plan_tool_calls(query: str) -> list[dict[str, Any]]:
    """mock 的"大脑"：按关键词决定这轮调哪些工具，保证多工具并行可被触发。"""
    text = query or ""
    if "删除" in text or "下线" in text:
        return [_call("asset_delete", {"asset_id": "asset-001"})]
    if "报告" in text:
        return [_call("report_generate", {"title": "资产风险周报",
                                          "asset_ids": ["asset-001", "asset-002"]})]
    if "记住" in text:
        return [_call("memory_write", {"content": text, "tags": ["user"]})]
    if any(k in text for k in ("回忆", "之前", "记得")):
        return [_call("memory_recall", {"query": text, "top_k": 3})]
    if "10.0.0.1" in text:
        return [_call("asset_detail", {"asset_id": "asset-001"})]
    return [
        _call("asset_search", {"query": text, "limit": 3}),
        _call("vuln_search", {"keyword": "高危", "severity": None}),
    ]


def _call(name: str, args: dict[str, Any]) -> dict[str, Any]:
    return {"name": name, "args": args, "id": f"call_{name}", "type": "tool_call"}


class MockChatModel(BaseChatModel):
    """确定性模型：无网可跑，支持脚本化输出用于协议违规等边界测试。"""

    responses: list[AIMessage] = Field(default_factory=list)
    chunk_size: int = 6
    delay_ms: int = 0
    _cursor: int = PrivateAttr(default=0)

    @property
    def _llm_type(self) -> str:
        return "agentflow-mock"

    def bind_tools(self, tools: Sequence[Any], **kwargs: Any):  # noqa: ANN401
        return self

    # ---------------- 内部 ----------------

    def _decision(self, messages: Sequence[BaseMessage]) -> AIMessage:
        if self.responses:
            index = min(self._cursor, len(self.responses) - 1)
            self._cursor += 1
            return self.responses[index]

        query = ""
        for message in reversed(messages):
            if isinstance(message, HumanMessage):
                query = message.content if isinstance(message.content, str) else str(message.content)
                break

        tool_results = [m for m in messages if isinstance(m, ToolMessage)]
        if tool_results:
            lines = []
            for item in tool_results[-4:]:
                text = item.content if isinstance(item.content, str) else str(item.content)
                lines.append(f"{item.name or 'tool'} → {text[:120]}")
            return AIMessage(content="根据工具返回：" + "；".join(lines) + "。结论已完成。")

        calls = plan_tool_calls(query)
        if calls:
            return AIMessage(content="", tool_calls=calls)
        return AIMessage(content=f"（mock）已完成对「{query}」的分析，无需调用工具。")

    # ---------------- LangChain 接口 ----------------

    def _generate(self, messages: Sequence[BaseMessage], stop: list[str] | None = None,
                  run_manager: CallbackManagerForLLMRun | None = None,
                  **kwargs: Any) -> ChatResult:  # noqa: ANN401
        return ChatResult(generations=[ChatGeneration(message=self._decision(messages))])

    async def _astream(self, messages: Sequence[BaseMessage], stop: list[str] | None = None,
                       run_manager: AsyncCallbackManagerForLLMRun | None = None,
                       **kwargs: Any) -> AsyncIterator[ChatGenerationChunk]:  # noqa: ANN401
        message = self._decision(messages)
        if message.tool_calls:
            chunks = [
                {"name": call["name"], "args": json.dumps(call["args"], ensure_ascii=False),
                 "id": call["id"], "index": index}
                for index, call in enumerate(message.tool_calls)
            ]
            yield ChatGenerationChunk(message=AIMessageChunk(content="", tool_call_chunks=chunks))
            return
        text = message.content if isinstance(message.content, str) else str(message.content)
        for start in range(0, len(text), max(1, self.chunk_size)):
            if self.delay_ms:
                await asyncio.sleep(self.delay_ms / 1000.0)
            piece = text[start:start + self.chunk_size]
            if run_manager is not None:
                await run_manager.on_llm_new_token(piece)
            yield ChatGenerationChunk(message=AIMessageChunk(content=piece))

    def _stream(self, messages: Sequence[BaseMessage], stop: list[str] | None = None,
                run_manager: CallbackManagerForLLMRun | None = None,
                **kwargs: Any) -> Iterator[ChatGenerationChunk]:  # noqa: ANN401
        message = self._decision(messages)
        if message.tool_calls:
            chunks = [
                {"name": call["name"], "args": json.dumps(call["args"], ensure_ascii=False),
                 "id": call["id"], "index": index}
                for index, call in enumerate(message.tool_calls)
            ]
            yield ChatGenerationChunk(message=AIMessageChunk(content="", tool_call_chunks=chunks))
            return
        text = message.content if isinstance(message.content, str) else str(message.content)
        for start in range(0, len(text), max(1, self.chunk_size)):
            yield ChatGenerationChunk(message=AIMessageChunk(content=text[start:start + self.chunk_size]))


def build_chat_model(settings):
    if settings.llm_provider == "openai":
        from langchain_openai import ChatOpenAI

        return ChatOpenAI(
            model=settings.llm_model,
            api_key=settings.llm_api_key,
            base_url=settings.llm_base_url,
            temperature=settings.llm_temperature,
        )
    return MockChatModel()
