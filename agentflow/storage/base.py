from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def sha256_hex(raw: str) -> str:
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def to_vector_literal(vec: list[float]) -> str:
    """pgvector 文本字面量：[0.1,0.2,...]。"""
    return "[" + ",".join(f"{x:.6f}" for x in vec) + "]"


@dataclass
class RunRecord:
    id: str
    tenant_id: int
    session_id: str | None
    query: str
    model: str
    status: str
    state_json: dict[str, Any] = field(default_factory=dict)
    error_code: str | None = None
    event_seq: int = 0
    prompt_tokens: int = 0
    completion_tokens: int = 0
    created_at: datetime = field(default_factory=utcnow)
    updated_at: datetime = field(default_factory=utcnow)


@dataclass
class ApprovalRecord:
    id: str
    run_id: str
    step_index: int
    tool_name: str
    args: dict[str, Any]
    status: str
    decided_by: str | None = None
    created_at: datetime = field(default_factory=utcnow)
    decided_at: datetime | None = None


@dataclass(frozen=True)
class MemoryItem:
    """召回结果：similarity 是向量相似度或字面命中率，score 是加权衰减后的最终得分。"""

    id: int | str
    content: str
    similarity: float
    score: float


@dataclass
class Stores:
    """一组存储实现的容器，pg 与 local 两套实现方法签名一致。"""

    runs: Any
    events: Any
    invocations: Any
    approvals: Any
    memories: Any
    closers: list[Any] = field(default_factory=list)

    async def close(self) -> None:
        for closer in self.closers:
            await closer()
