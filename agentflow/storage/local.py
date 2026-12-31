"""本地存储实现：无中间件即可跑通全部流程，用于测试与演示。

语义与 pg 实现保持一致（幂等唯一键、审批 CAS、事件 seq 单调），
差别只在并发边界：本地实现仅单进程有效。
"""

from __future__ import annotations

import asyncio
import math
import uuid
from datetime import datetime, timezone

from .base import ApprovalRecord, MemoryItem, RunRecord, Stores, sha256_hex, utcnow


class LocalRunStore:
    def __init__(self) -> None:
        self._runs: dict[str, dict] = {}
        self._lock = asyncio.Lock()

    async def create(self, run_id: str, tenant_id: int, session_id: str | None,
                     query: str, model: str) -> None:
        async with self._lock:
            self._runs[run_id] = {
                "id": run_id, "tenant_id": tenant_id, "session_id": session_id,
                "query": query, "model": model, "status": "PENDING",
                "state_json": {}, "error_code": None, "event_seq": 0,
                "prompt_tokens": 0, "completion_tokens": 0,
                "created_at": utcnow(), "updated_at": utcnow(),
            }

    async def get(self, run_id: str) -> RunRecord | None:
        row = self._runs.get(run_id)
        return RunRecord(**row) if row else None

    async def update_status(self, run_id: str, status: str, error_code: str | None = None) -> None:
        async with self._lock:
            row = self._runs.get(run_id)
            if row:
                row["status"] = status
                row["error_code"] = error_code
                row["updated_at"] = utcnow()

    async def set_state(self, run_id: str, state: dict) -> None:
        async with self._lock:
            row = self._runs.get(run_id)
            if row:
                row["state_json"] = state
                row["updated_at"] = utcnow()

    async def add_tokens(self, run_id: str, prompt_tokens: int, completion_tokens: int) -> None:
        async with self._lock:
            row = self._runs.get(run_id)
            if row:
                row["prompt_tokens"] += prompt_tokens
                row["completion_tokens"] += completion_tokens

    async def next_event_seq(self, run_id: str) -> int:
        async with self._lock:
            row = self._runs.get(run_id)
            row["event_seq"] += 1
            return row["event_seq"]


class LocalEventStore:
    def __init__(self) -> None:
        self._events: dict[str, list[dict]] = {}
        self._lock = asyncio.Lock()

    async def append(self, run_id: str, seq: int, type_: str, payload: dict) -> None:
        async with self._lock:
            bucket = self._events.setdefault(run_id, [])
            if any(e["seq"] == seq for e in bucket):
                return  # (run_id, seq) 幂等，与 PG 主键约束等价
            bucket.append({"run_id": run_id, "seq": seq, "type": type_,
                           "payload": payload, "created_at": utcnow().isoformat()})

    async def list_after(self, run_id: str, after_seq: int, limit: int = 500) -> list[dict]:
        async with self._lock:
            bucket = self._events.get(run_id, [])
            return [e for e in bucket if e["seq"] > after_seq][:limit]


class LocalInvocationStore:
    def __init__(self) -> None:
        self._rows: dict[tuple[str, str], dict] = {}
        self._lock = asyncio.Lock()

    async def get(self, run_id: str, tool_call_id: str) -> dict | None:
        row = self._rows.get((run_id, tool_call_id))
        return row["result"] if row else None

    async def put_if_absent(self, run_id: str, tool_call_id: str, tool_name: str,
                            result: dict) -> bool:
        async with self._lock:
            key = (run_id, tool_call_id)
            if key in self._rows:
                return False
            self._rows[key] = {"tool_name": tool_name, "result": result}
            return True


class LocalApprovalStore:
    def __init__(self, runs: "LocalRunStore | None" = None) -> None:
        self._rows: dict[str, dict] = {}
        self._by_run_step: dict[tuple[str, int], str] = {}
        self._lock = asyncio.Lock()
        self._runs = runs

    async def create_or_get(self, run_id: str, step_index: int, tool_name: str,
                            args: dict) -> tuple[ApprovalRecord, bool]:
        async with self._lock:
            key = (run_id, step_index)
            existing = self._by_run_step.get(key)
            if existing:
                return ApprovalRecord(**self._rows[existing]), False
            approval_id = uuid.uuid4().hex
            row = {
                "id": approval_id, "run_id": run_id, "step_index": step_index,
                "tool_name": tool_name, "args": args, "status": "PENDING",
                "decided_by": None, "created_at": utcnow(), "decided_at": None,
            }
            self._rows[approval_id] = row
            self._by_run_step[key] = approval_id
            return ApprovalRecord(**row), True

    async def get(self, approval_id: str) -> ApprovalRecord | None:
        row = self._rows.get(approval_id)
        return ApprovalRecord(**row) if row else None

    async def get_by_run(self, run_id: str) -> ApprovalRecord | None:
        for row in self._rows.values():
            if row["run_id"] == run_id:
                return ApprovalRecord(**row)
        return None

    async def decide(self, approval_id: str, approved: bool, by: str) -> bool:
        """CAS：只有 PENDING 能被改一次，重复审批返回 False。"""
        async with self._lock:
            row = self._rows.get(approval_id)
            if not row or row["status"] != "PENDING":
                return False
            row["status"] = "APPROVED" if approved else "REJECTED"
            row["decided_by"] = by
            row["decided_at"] = utcnow()
            return True

    async def expire(self, approval_id: str) -> bool:
        async with self._lock:
            row = self._rows.get(approval_id)
            if not row or row["status"] != "PENDING":
                return False
            row["status"] = "EXPIRED"
            row["decided_at"] = utcnow()
            return True

    async def list_expired(self, timeout_minutes: int, limit: int = 50) -> list[ApprovalRecord]:
        now = utcnow()
        expired = []
        for row in self._rows.values():
            if row["status"] != "PENDING":
                continue
            created = row["created_at"]
            if created.tzinfo is None:
                created = created.replace(tzinfo=timezone.utc)
            if (now - created).total_seconds() >= timeout_minutes * 60:
                expired.append(ApprovalRecord(**row))
            if len(expired) >= limit:
                break
        return expired

    async def list_pending(self, tenant_id: int) -> list[ApprovalRecord]:
        pending = []
        for row in self._rows.values():
            if row["status"] != "PENDING":
                continue
            if self._runs is not None:
                run = await self._runs.get(row["run_id"])
                if not run or run.tenant_id != tenant_id:
                    continue
            pending.append(ApprovalRecord(**row))
        return pending


class LocalMemoryStore:
    def __init__(self) -> None:
        self._rows: list[dict] = []
        self._hashes: set[tuple[int, str]] = set()
        self._next_id = 1
        self._lock = asyncio.Lock()

    async def upsert(self, tenant_id: int, session_id: str | None, content: str,
                     embedding: list[float], weight: float) -> bool:
        async with self._lock:
            key = (tenant_id, sha256_hex(content))
            if key in self._hashes:
                return False
            self._hashes.add(key)
            self._rows.append({
                "id": self._next_id, "tenant_id": tenant_id, "session_id": session_id,
                "content": content, "embedding": list(embedding), "weight": weight,
                "created_at": utcnow(),
            })
            self._next_id += 1
            return True

    async def vector_search(self, tenant_id: int, embedding: list[float],
                            limit: int) -> list[dict]:
        scored = []
        for row in self._rows:
            if row["tenant_id"] != tenant_id:
                continue
            similarity = _cosine(embedding, row["embedding"])
            scored.append({
                "id": row["id"], "content": row["content"], "weight": row["weight"],
                "age_days": _age_days(row["created_at"]), "similarity": similarity,
            })
        scored.sort(key=lambda r: r["similarity"], reverse=True)
        return scored[:limit]

    async def keyword_search(self, tenant_id: int, keywords: list[str],
                             limit: int) -> list[dict]:
        usable = [k for k in keywords if k and k.strip()]
        if not usable:
            return []
        rows = []
        for row in self._rows:
            if row["tenant_id"] != tenant_id:
                continue
            content = row["content"]
            hits = sum(1 for k in usable if k.lower() in content.lower())
            if hits == 0:
                continue
            rows.append({
                "id": row["id"], "content": content, "weight": row["weight"],
                "age_days": _age_days(row["created_at"]),
                "similarity": hits / len(usable),
            })
        rows.sort(key=lambda r: (r["similarity"], -r["age_days"]), reverse=True)
        return rows[:limit]

    async def count(self, tenant_id: int) -> int:
        return sum(1 for r in self._rows if r["tenant_id"] == tenant_id)


def _cosine(a: list[float], b: list[float]) -> float:
    if not a or not b:
        return 0.0
    dot = sum(x * y for x, y in zip(a, b))
    na = math.sqrt(sum(x * x for x in a))
    nb = math.sqrt(sum(y * y for y in b))
    if na == 0 or nb == 0:
        return 0.0
    return dot / (na * nb)


def _age_days(created_at: datetime) -> float:
    if created_at.tzinfo is None:
        created_at = created_at.replace(tzinfo=timezone.utc)
    return (datetime.now(timezone.utc) - created_at).total_seconds() / 86400.0


def build_local_stores() -> Stores:
    runs = LocalRunStore()
    return Stores(
        runs=runs,
        events=LocalEventStore(),
        invocations=LocalInvocationStore(),
        approvals=LocalApprovalStore(runs),
        memories=LocalMemoryStore(),
    )
