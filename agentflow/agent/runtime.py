"""运行时：负责 run 生命周期、状态落库、事件收尾与审批恢复。"""

from __future__ import annotations

import asyncio
import logging
import time
import uuid
from typing import Any

from langgraph.types import Command

from ..approval.service import ApprovalService
from ..config import Settings
from ..events import EventBus
from ..storage.base import RunRecord, utcnow
from .graph import GraphDeps

log = logging.getLogger(__name__)


class RunNotFound(Exception):
    pass


class AgentRuntime:
    def __init__(self, deps: GraphDeps, graph: Any, settings: Settings,
                 approvals: ApprovalService, metrics: Any = None) -> None:
        self.deps = deps
        self.graph = graph
        self.settings = settings
        self.approvals = approvals
        self.metrics = metrics
        self._tasks: dict[str, asyncio.Task] = {}

    # ---------------- 生命周期 ----------------

    def config(self, run_id: str) -> dict:
        return {"configurable": {"thread_id": run_id}, "recursion_limit": 100}

    async def create(self, tenant_id: int, session_id: str | None, query: str,
                     model: str | None = None, run_id: str | None = None) -> str:
        run_id = run_id or uuid.uuid4().hex
        await self.deps.runs.create(run_id, tenant_id, session_id, query,
                                    model or self.settings.llm_model)
        return run_id

    async def run_sync(self, tenant_id: int, session_id: str | None, query: str,
                       model: str | None = None, run_id: str | None = None) -> RunRecord:
        run_id = await self.create(tenant_id, session_id, query, model, run_id)
        await self._execute(run_id)
        record = await self.deps.runs.get(run_id)
        if record is None:
            raise RunNotFound(run_id)
        return record

    async def start_background(self, tenant_id: int, session_id: str | None, query: str,
                               model: str | None = None,
                               run_id: str | None = None) -> str:
        run_id = await self.create(tenant_id, session_id, query, model, run_id)
        self._tasks[run_id] = asyncio.create_task(self._execute(run_id))
        return run_id

    async def get(self, run_id: str) -> RunRecord:
        record = await self.deps.runs.get(run_id)
        if record is None:
            raise RunNotFound(run_id)
        return record

    # ---------------- 执行 ----------------

    async def _execute(self, run_id: str) -> None:
        record = await self.deps.runs.get(run_id)
        if record is None:
            return
        await self.deps.runs.update_status(run_id, "RUNNING")
        initial = {
            "run_id": run_id,
            "tenant_id": record.tenant_id,
            "session_id": record.session_id,
            "query": record.query,
        }
        started = time.perf_counter()
        try:
            result = await self.graph.ainvoke(initial, self.config(run_id))
        except asyncio.CancelledError:
            await self._mark_canceled(run_id)
            await self._record_metrics(run_id, started)
            return
        except Exception as exc:  # noqa: BLE001
            log.exception("run 执行失败 runId=%s", run_id)
            await self.deps.runs.update_status(run_id, "FAILED", "INTERNAL")
            await self.deps.bus.emit(run_id, "run.failed",
                                     {"code": "INTERNAL", "message": str(exc)})
            await self._record_metrics(run_id, started)
            return
        await self._finalize(run_id, result)
        await self._record_metrics(run_id, started)

    async def _finalize(self, run_id: str, result: dict) -> None:
        if "__interrupt__" in result:
            # 挂起：tools 节点已写入 approvalId 等快照字段，这里做增量合并而不是覆盖
            existing = (await self.deps.runs.get(run_id))
            state = dict(existing.state_json) if existing else {}
            state.update({
                "status": "WAITING_APPROVAL",
                "step": result.get("step"),
                "pending": result.get("pending"),
                "promptPrefix": result.get("prompt_fingerprint"),
            })
            await self.deps.runs.set_state(run_id, state)
            return

        metrics = {
            "steps": int(result.get("step") or 0),
            "toolCalls": int(result.get("tool_calls") or 0),
            "tokens": int(result.get("tokens") or 0),
            "promptPrefix": result.get("prompt_fingerprint"),
        }
        await self.deps.runs.add_tokens(run_id, int(result.get("prompt_tokens") or 0),
                                        int(result.get("completion_tokens") or 0))
        reason = result.get("terminate_reason")
        if reason:
            code = result.get("error_code") or "TERMINATED"
            if code == "APPROVAL_REJECTED":
                # 驳回是"人主动取消"，不是系统失败，状态与事件都要与失败区分
                await self.deps.runs.update_status(run_id, "CANCELED", code)
                await self.deps.runs.set_state(run_id, {**metrics, "error": reason})
                await self.deps.bus.emit(run_id, "run.rejected",
                                         {"code": code, "message": reason, **metrics})
                return
            await self.deps.runs.update_status(run_id, "FAILED", code)
            await self.deps.runs.set_state(run_id, {**metrics, "error": reason})
            await self.deps.bus.emit(run_id, "run.failed",
                                     {"code": code, "message": reason, **metrics})
            return

        answer = result.get("final_answer") or ""
        await self.deps.runs.update_status(run_id, "SUCCEEDED")
        await self.deps.runs.set_state(run_id, {**metrics, "answer": answer})
        await self.deps.bus.emit(run_id, "run.finished",
                                 {"answer": answer, **metrics})

    # ---------------- 审批恢复 ----------------

    async def decide(self, approval_id: str, approved: bool, by: str) -> tuple[str, str]:
        record = await self.approvals.decide(approval_id, approved, by)
        run = await self.deps.runs.get(record.run_id)
        if run is None:
            raise RunNotFound(record.run_id)
        paused_seconds = max(0.0, (utcnow() - run.updated_at).total_seconds())
        self._tasks[run.id] = asyncio.create_task(
            self._resume(run.id, approved, by, paused_seconds))
        return record.run_id, record.status

    async def _resume(self, run_id: str, approved: bool, by: str,
                      paused_seconds: float) -> None:
        config = self.config(run_id)
        snapshot = await self.graph.aget_state(config)
        values = snapshot.values or {}
        # 审批等待不计入墙钟预算，否则挂起久了续跑必然被 Fifth Gate 判超时
        await self.graph.aupdate_state(config, {
            "paused_total": float(values.get("paused_total") or 0.0) + paused_seconds,
        })
        await self.deps.runs.update_status(run_id, "RUNNING")
        try:
            result = await self.graph.ainvoke(
                Command(resume={"approved": approved, "by": by}), config)
        except Exception as exc:  # noqa: BLE001
            log.exception("审批后续跑失败 runId=%s", run_id)
            await self.deps.runs.update_status(run_id, "FAILED", "RESUME_FAILED")
            await self.deps.bus.emit(run_id, "run.failed",
                                     {"code": "RESUME_FAILED", "message": str(exc)})
            return
        await self._finalize(run_id, result)

    # ---------------- 取消 / 超时收敛 ----------------

    async def cancel(self, run_id: str) -> str:
        """客户端主动取消：运行中的任务直接 cancel，挂起中的直接把状态收掉。"""
        record = await self.get(run_id)
        task = self._tasks.get(run_id)
        if task is not None and not task.done():
            task.cancel()
            return "CANCELING"
        if record.status in {"PENDING", "RUNNING", "WAITING_APPROVAL"}:
            await self._mark_canceled(run_id)
            return "CANCELED"
        return "NOT_CANCELABLE"

    async def _mark_canceled(self, run_id: str) -> None:
        await self.deps.runs.update_status(run_id, "CANCELED", "CLIENT_CANCELED")
        await self.deps.bus.emit(run_id, "run.canceled", {"code": "CLIENT_CANCELED"})

    async def _record_metrics(self, run_id: str, started: float) -> None:
        if self.metrics is None:
            return
        record = await self.deps.runs.get(run_id)
        status = record.status if record else "UNKNOWN"
        self.metrics.inc("agentflow_runs_total", {"status": status})
        self.metrics.observe("agentflow_run_duration_seconds", time.perf_counter() - started)

    async def expire_approvals(self) -> int:
        """审批超时对账：PENDING 超过阈值 → EXPIRED，run 以 APPROVAL_TIMEOUT 收敛。"""
        if self.settings.approval_timeout_minutes <= 0:
            return 0
        expired = 0
        for record in await self.approvals.list_expired():
            if not await self.approvals.expire(record.id):
                continue
            expired += 1
            await self.deps.runs.update_status(record.run_id, "TIMEOUT", "APPROVAL_TIMEOUT")
            await self.deps.runs.set_state(record.run_id, {
                "status": "TIMEOUT", "error": "审批超时未决策",
                "approvalId": record.id, "tool": record.tool_name,
            })
            await self.deps.bus.emit(record.run_id, "run.failed", {
                "code": "APPROVAL_TIMEOUT",
                "message": f"审批 {self.settings.approval_timeout_minutes} 分钟未决策",
                "approvalId": record.id, "tool": record.tool_name,
            })
        if self.metrics is not None and expired:
            self.metrics.inc("agentflow_approval_expired_total", value=expired)
        return expired
