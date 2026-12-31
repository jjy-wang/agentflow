"""循环守卫：五道闸把单 run 的时长、成本、重复行为锁进确定上界。"""

from __future__ import annotations

import hashlib
import json
import math
from dataclasses import dataclass


@dataclass(frozen=True)
class GuardLimits:
    max_steps: int = 12
    max_tool_calls: int = 8
    wall_clock_seconds: float = 120.0
    token_budget: int = 32_000
    repeat_limit: int = 2


@dataclass
class GuardInput:
    step: int
    tool_calls: int
    tokens: int
    elapsed_seconds: float
    fingerprint: str | None = None
    last_fingerprint: str | None = None
    repeat_count: int = 0


@dataclass
class GuardDecision:
    terminate: bool
    reason: str | None = None
    code: str | None = None


def check(state: GuardInput, limits: GuardLimits) -> GuardDecision:
    if state.step > limits.max_steps:
        return GuardDecision(True, f"已达最大步数 {limits.max_steps}", "MAX_STEPS")
    if state.tool_calls > limits.max_tool_calls:
        return GuardDecision(True, f"已达最大工具调用次数 {limits.max_tool_calls}", "MAX_TOOL_CALLS")
    if state.elapsed_seconds > limits.wall_clock_seconds:
        return GuardDecision(
            True,
            f"墙钟超时 {limits.wall_clock_seconds:.0f}s（实际 {state.elapsed_seconds:.1f}s）",
            "WALL_CLOCK_TIMEOUT",
        )
    if state.tokens > limits.token_budget:
        return GuardDecision(True, f"token 预算耗尽（{state.tokens} > {limits.token_budget}）",
                             "TOKEN_BUDGET")
    if (
        state.fingerprint
        and state.last_fingerprint == state.fingerprint
        and state.repeat_count + 1 >= limits.repeat_limit
    ):
        return GuardDecision(True, "检测到连续相同工具调用，判定原地打转", "REPEAT_CALL")
    return GuardDecision(False)


def tool_fingerprint(name: str, args: dict) -> str:
    """对 (工具名, 参数) 做稳定哈希：参数键排序，避免字典顺序影响判定。"""
    canonical = json.dumps({"name": name, "args": args}, ensure_ascii=False, sort_keys=True)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]


def estimate_tokens(text: str) -> int:
    """粗估：CJK 约 1 token/字，拉丁按 4 字符 1 token，取偏保守值。"""
    if not text:
        return 0
    cjk = sum(1 for ch in text if "\u4e00" <= ch <= "\u9fff")
    other = len(text) - cjk
    return int(cjk + math.ceil(other / 4))
