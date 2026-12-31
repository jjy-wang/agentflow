"""工具执行器：有界并发 + 幂等 + 单点失败降级。

事件顺序约定：
1. 所有 tool.call 按模型给出的原始顺序先发，前端可先渲染占位；
2. tool.result 按实际完成顺序发，用 callId 关联，允许乱序；
3. 回灌给模型的 ToolMessage 按原始顺序排列，保证上下文可复现。
"""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass
from typing import Any

from pydantic import ValidationError

from ..events import EventBus
from ..protocol import ToolCall
from .registry import ToolContext, ToolError, ToolRegistry

CACHED = "CACHED"


@dataclass
class ToolOutcome:
    call_id: str
    name: str
    ok: bool
    payload: str
    code: str | None = None
    cached: bool = False
    duration_ms: int = 0


class ToolExecutor:
    def __init__(self, registry: ToolRegistry, invocations, bus: EventBus,
                 max_concurrency: int = 4, timeout_s: float = 10.0,
                 metrics=None) -> None:
        self.registry = registry
        self.invocations = invocations
        self.bus = bus
        self.max_concurrency = max_concurrency
        self.timeout_s = timeout_s
        self.metrics = metrics

    async def execute(self, run_id: str, calls: list[ToolCall],
                      ctx: ToolContext) -> list[ToolOutcome]:
        for call in calls:
            await self.bus.emit(run_id, "tool.call", {
                "callId": call.id, "tool": call.name, "args": call.args,
            })

        semaphore = asyncio.Semaphore(self.max_concurrency)

        async def run_one(call: ToolCall) -> ToolOutcome:
            async with semaphore:
                return await self._run_one(run_id, call, ctx)

        outcomes = await asyncio.gather(*(run_one(call) for call in calls))
        by_id = {outcome.call_id: outcome for outcome in outcomes}
        return [by_id[call.id] for call in calls]

    async def _run_one(self, run_id: str, call: ToolCall, ctx: ToolContext) -> ToolOutcome:
        started = time.perf_counter()
        cached = await self.invocations.get(run_id, call.id)
        if cached is not None:
            # 存储里的 result 已是 JSON 文本，直接复用，避免二次编码
            payload = cached if isinstance(cached, str) else _dumps(cached)
            outcome = ToolOutcome(call.id, call.name, True, payload, CACHED, True,
                                  int((time.perf_counter() - started) * 1000))
            await self._emit_result(run_id, outcome)
            return outcome

        spec = self.registry.get(call.name)
        if spec is None:
            return await self._fail(run_id, call, f"工具不存在：{call.name}", "TOOL_NOT_FOUND", started)

        try:
            validated = spec.args_model.model_validate(call.args)
        except ValidationError as exc:
            detail = "; ".join(f"{'.'.join(str(x) for x in err['loc'])}: {err['msg']}"
                               for err in exc.errors()[:3])
            return await self._fail(run_id, call, f"参数校验失败：{detail}", "TOOL_ARGS_INVALID", started)

        try:
            result = await asyncio.wait_for(spec.handler(validated, ctx), timeout=self.timeout_s)
        except asyncio.TimeoutError:
            return await self._fail(run_id, call, f"工具执行超时（{self.timeout_s:.0f}s）",
                                    "TOOL_TIMEOUT", started)
        except ToolError as exc:
            return await self._fail(run_id, call, str(exc), "TOOL_ERROR", started)
        except Exception as exc:  # noqa: BLE001
            return await self._fail(run_id, call, f"工具异常：{exc}", "TOOL_EXCEPTION", started)

        payload = _dumps(result if isinstance(result, dict) else {"result": result})
        await self.invocations.put_if_absent(run_id, call.id, call.name, payload)
        outcome = ToolOutcome(call.id, call.name, True, payload, None, False,
                              int((time.perf_counter() - started) * 1000))
        await self._emit_result(run_id, outcome)
        return outcome

    async def _fail(self, run_id: str, call: ToolCall, message: str, code: str,
                    started: float) -> ToolOutcome:
        outcome = ToolOutcome(call.id, call.name, False, _dumps({"error": message, "code": code}),
                              code, False, int((time.perf_counter() - started) * 1000))
        await self._emit_result(run_id, outcome)
        return outcome

    async def _emit_result(self, run_id: str, outcome: ToolOutcome) -> None:
        payload: dict[str, Any] = {
            "callId": outcome.call_id, "tool": outcome.name, "ok": outcome.ok,
            "cached": outcome.cached, "durationMs": outcome.duration_ms,
        }
        if outcome.code:
            payload["code"] = outcome.code
        await self.bus.emit(run_id, "tool.result", payload)
        if self.metrics is not None:
            ok = str(outcome.ok).lower()
            self.metrics.inc("agentflow_tool_calls_total", {"ok": ok})
            self.metrics.observe("agentflow_tool_duration_seconds",
                                 outcome.duration_ms / 1000.0,
                                 {"tool": outcome.name, "ok": ok})


def _dumps(value: Any) -> str:
    import json

    return json.dumps(value, ensure_ascii=False, default=str)
