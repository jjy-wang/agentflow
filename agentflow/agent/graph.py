"""LangGraph 编排：ReAct 循环 + 协议自愈 + 五道闸 + 工具并行 + 人工审批。

图结构：
    START → prepare → agent ─┬─(协议违规)→ protocol_retry → agent
                             ├─(有工具调用)→ tools → guard ─┬→ agent
                             └─(直接作答)→ END             └→ END
"""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass
from typing import Annotated, Any, TypedDict

from langchain_core.messages import AIMessage, HumanMessage, SystemMessage, ToolMessage
from langgraph.graph import END, START, StateGraph
from langgraph.graph.message import add_messages
from langgraph.types import interrupt

from ..config import Settings
from ..events import EventBus
from ..llm.models import MockChatModel
from ..memory.service import MemoryService
from ..protocol import ToolCall, parse_output, repair_message
from ..tools import HIGH, ToolContext, ToolExecutor, ToolRegistry
from .context import fit_history
from .guard import GuardInput, GuardLimits, check, estimate_tokens, tool_fingerprint
from .prompts import build_system_prompt


class AgentState(TypedDict, total=False):
    run_id: str
    tenant_id: int
    session_id: str | None
    query: str
    messages: Annotated[list[Any], add_messages]
    step: int
    tool_calls: int
    tokens: int
    started_at: float
    paused_total: float
    last_fingerprint: str | None
    repeat_count: int
    pending: list[dict]
    final_answer: str | None
    terminate_reason: str | None
    error_code: str | None
    protocol_retries: int
    protocol_error: str | None
    prompt_fingerprint: str | None
    memory_block: str


@dataclass
class GraphDeps:
    settings: Settings
    model: Any
    registry: ToolRegistry
    executor: ToolExecutor
    bus: EventBus
    runs: Any
    approvals: Any
    memory: MemoryService
    checkpointer: Any


def _limits(settings: Settings) -> GuardLimits:
    return GuardLimits(
        max_steps=settings.max_steps,
        max_tool_calls=settings.max_tool_calls,
        wall_clock_seconds=settings.max_wall_clock_ms / 1000.0,
        token_budget=settings.token_budget,
        repeat_limit=settings.repeat_limit,
    )


def _elapsed(state: AgentState) -> float:
    return max(0.0, time.time() - float(state.get("started_at") or time.time())
               - float(state.get("paused_total") or 0.0))


def _serialize(calls: list[ToolCall]) -> list[dict]:
    return [{"id": call.id, "name": call.name, "args": call.args} for call in calls]


def _deserialize(raw: list[dict]) -> list[ToolCall]:
    return [ToolCall(id=item["id"], name=item["name"], args=item.get("args") or {})
            for item in raw]


async def _call_model(deps: GraphDeps, run_id: str, messages: list, step: int,
                      timeout_s: float) -> tuple[Any, int]:
    """流式调用模型：逐段发 llm.delta，返回聚合后的消息与估算 token。"""
    started = time.perf_counter()
    first_token_ms: int | None = None
    aggregate = None
    async with asyncio.timeout(timeout_s):
        async for chunk in deps.model.astream(messages):
            piece = chunk.content if isinstance(chunk.content, str) else ""
            if piece and first_token_ms is None:
                first_token_ms = int((time.perf_counter() - started) * 1000)
            if piece:
                await deps.bus.emit(run_id, "llm.delta", {"step": step, "text": piece})
            aggregate = chunk if aggregate is None else aggregate + chunk
    if aggregate is None:
        aggregate = await deps.model.ainvoke(messages)
    usage = estimate_tokens(aggregate.content if isinstance(aggregate.content, str) else "")
    for call in getattr(aggregate, "tool_calls", []) or []:
        usage += estimate_tokens(str(call.get("args")))
    await deps.bus.emit(run_id, "llm.completed", {
        "step": step,
        "ttftMs": first_token_ms,
        "durationMs": int((time.perf_counter() - started) * 1000),
        "tokens": usage,
    })
    return aggregate, usage


def build_graph(deps: GraphDeps):
    settings = deps.settings
    limits = _limits(settings)

    async def prepare(state: AgentState) -> dict:
        run_id = state["run_id"]
        memory_block = ""
        if settings.memory_pre_retrieval_top_k > 0:
            try:
                memory_block = await deps.memory.pre_retrieve(
                    state["tenant_id"], state["query"], settings.memory_pre_retrieval_top_k)
            except Exception:  # noqa: BLE001
                memory_block = ""
        system, fingerprint = build_system_prompt(deps.registry.specs(), memory=memory_block)
        await deps.bus.emit(run_id, "run.started", {
            "query": state["query"], "model": settings.llm_model,
            "promptPrefix": fingerprint, "memoryInjected": bool(memory_block),
        })
        return {
            "messages": [SystemMessage(content=system), HumanMessage(content=state["query"])],
            "started_at": time.time(),
            "step": 0, "tool_calls": 0, "tokens": 0, "paused_total": 0.0,
            "repeat_count": 0, "protocol_retries": 0, "protocol_error": None,
            "pending": [], "final_answer": None, "terminate_reason": None,
            "prompt_fingerprint": fingerprint, "memory_block": memory_block,
        }

    async def agent_node(state: AgentState) -> dict:
        run_id = state["run_id"]
        step = int(state.get("step") or 0) + 1
        pre = check(GuardInput(step=step, tool_calls=int(state.get("tool_calls") or 0),
                               tokens=int(state.get("tokens") or 0), elapsed_seconds=_elapsed(state)), limits)
        if pre.terminate:
            return {"step": step, "terminate_reason": pre.reason, "error_code": pre.code}

        await deps.bus.emit(run_id, "step.started", {"step": step, "kind": "MODEL"})
        budget = int(settings.context_budget_tokens * settings.history_ratio)
        history, dropped, compressed = fit_history(state["messages"], budget)
        if compressed:
            await deps.bus.emit(run_id, "context.compressed", {"step": step, "dropped": dropped})

        try:
            message, usage = await _call_model(deps, run_id, history, step, settings.step_timeout_s)
        except (asyncio.TimeoutError, TimeoutError):
            return {"step": step,
                    "terminate_reason": f"单步超时（{settings.step_timeout_s:.0f}s）",
                    "error_code": "STEP_TIMEOUT"}

        tokens = int(state.get("tokens") or 0) + usage
        parsed = parse_output(message)

        if parsed.error:
            retries = int(state.get("protocol_retries") or 0)
            if retries >= settings.protocol_retries:
                await deps.bus.emit(run_id, "protocol.invalid", {
                    "step": step, "retries": retries, "error": parsed.error})
                return {"step": step, "tokens": tokens, "protocol_error": parsed.error,
                        "terminate_reason": f"输出协议连续 {retries + 1} 次违规",
                        "error_code": "PROTOCOL_INVALID"}
            await deps.bus.emit(run_id, "step.started", {
                "step": step, "kind": "PROTOCOL_RETRY", "retry": retries + 1,
                "error": parsed.error,
            })
            return {
                "step": step, "tokens": tokens, "protocol_retries": retries + 1,
                "protocol_error": parsed.error,
                # 违规输出只以纯文本留档，不落 tool_calls，避免上下文配对污染
                "messages": [AIMessage(content=parsed.text or ""),
                             SystemMessage(content=repair_message(parsed.error))],
            }

        if parsed.tool_calls:
            fingerprint = tool_fingerprint(parsed.tool_calls[0].name, parsed.tool_calls[0].args)
            repeated = fingerprint == state.get("last_fingerprint")
            repeat_count = int(state.get("repeat_count") or 0) + 1 if repeated else 0
            decision = check(GuardInput(
                step=step,
                tool_calls=int(state.get("tool_calls") or 0) + len(parsed.tool_calls),
                tokens=tokens,
                elapsed_seconds=_elapsed(state),
                fingerprint=fingerprint,
                last_fingerprint=state.get("last_fingerprint"),
                repeat_count=repeat_count,
            ), limits)
            if decision.terminate:
                return {"step": step, "tokens": tokens, "messages": [message],
                        "terminate_reason": decision.reason, "error_code": decision.code}
            return {
                "step": step, "tokens": tokens, "messages": [message],
                "pending": _serialize(parsed.tool_calls), "protocol_error": None,
                "last_fingerprint": fingerprint, "repeat_count": repeat_count,
            }

        return {"step": step, "tokens": tokens, "messages": [message], "pending": [],
                "protocol_error": None, "final_answer": parsed.text}

    async def protocol_retry_node(state: AgentState) -> dict:
        return {"protocol_error": None}

    async def tools_node(state: AgentState) -> dict:
        run_id = state["run_id"]
        calls = _deserialize(state.get("pending") or [])
        ctx = ToolContext(run_id=run_id, tenant_id=state["tenant_id"],
                          session_id=state.get("session_id"), memory=deps.memory)

        high_risk = [call for call in calls
                     if (spec := deps.registry.get(call.name)) is not None and spec.risk == HIGH]
        if high_risk:
            call = high_risk[0]
            record, created = await deps.approvals.request(run_id, int(state.get("step") or 0),
                                                           call.name, call.args)
            await deps.runs.update_status(run_id, "WAITING_APPROVAL")
            await deps.runs.set_state(run_id, {
                "status": "WAITING_APPROVAL", "step": state.get("step"),
                "pending": _serialize(calls), "approvalId": record.id,
            })
            if created:
                await deps.bus.emit(run_id, "run.waiting_approval", {
                    "approvalId": record.id, "tool": call.name, "args": call.args,
                    "callId": call.id, "step": state.get("step"),
                    "pending": _serialize(calls),
                    "timeoutMinutes": deps.settings.approval_timeout_minutes,
                })
            # 挂起：不占线程、不持租约，等审批后从 checkpoint 续跑
            decision = interrupt({"approvalId": record.id, "tool": call.name,
                                  "args": call.args, "runId": run_id})
            approved = bool(isinstance(decision, dict) and decision.get("approved"))
            if not approved:
                # 状态与终态事件统一交给 runtime 收尾，避免同一语义发两次事件
                return {"terminate_reason": "人工审批被驳回", "error_code": "APPROVAL_REJECTED",
                        "pending": []}
            await deps.runs.update_status(run_id, "RUNNING")
            await deps.bus.emit(run_id, "run.approval_granted", {
                "approvalId": record.id, "tool": call.name,
                "by": decision.get("by"),
            })

        outcomes = await deps.executor.execute(run_id, calls, ctx)
        messages = [
            ToolMessage(content=outcome.payload, tool_call_id=outcome.call_id, name=outcome.name)
            for outcome in outcomes
        ]
        token_extra = sum(estimate_tokens(outcome.payload) for outcome in outcomes)
        return {
            "messages": messages, "pending": [],
            "tool_calls": int(state.get("tool_calls") or 0) + len(calls),
            "tokens": int(state.get("tokens") or 0) + token_extra,
        }

    async def guard_node(state: AgentState) -> dict:
        decision = check(GuardInput(
            step=int(state.get("step") or 0), tool_calls=int(state.get("tool_calls") or 0),
            tokens=int(state.get("tokens") or 0), elapsed_seconds=_elapsed(state),
        ), limits)
        if decision.terminate:
            return {"terminate_reason": decision.reason, "error_code": decision.code}
        return {}

    def route_after_agent(state: AgentState) -> str:
        if state.get("terminate_reason"):
            return END
        if state.get("protocol_error"):
            return "protocol_retry"
        if state.get("pending"):
            return "tools"
        return END

    def route_after_guard(state: AgentState) -> str:
        return END if state.get("terminate_reason") else "agent"

    builder = StateGraph(AgentState)
    builder.add_node("prepare", prepare)
    builder.add_node("agent", agent_node)
    builder.add_node("protocol_retry", protocol_retry_node)
    builder.add_node("tools", tools_node)
    builder.add_node("guard", guard_node)
    builder.add_edge(START, "prepare")
    builder.add_edge("prepare", "agent")
    builder.add_conditional_edges("agent", route_after_agent,
                                  {"protocol_retry": "protocol_retry", "tools": "tools",
                                   END: END})
    builder.add_edge("protocol_retry", "agent")
    builder.add_edge("tools", "guard")
    builder.add_conditional_edges("guard", route_after_guard, {"agent": "agent", END: END})
    return builder.compile(checkpointer=deps.checkpointer)


__all__ = ["AgentState", "GraphDeps", "MockChatModel", "build_graph"]
