"""人工审批（HITL）：挂起语义落在 LangGraph interrupt + checkpoint 上。

设计要点：
1. 审批单以 `(run_id, step_index)` 唯一，节点重跑或客户端重试都复用同一张单；
2. 决策用 CAS（PENDING → APPROVED/REJECTED），重复审批不会二次生效；
3. 通过后不是"重新生成参数再执行"，而是从 checkpoint 续跑，只补执行挂起的那批工具，
   历史已执行工具由 `(run_id, tool_call_id)` 幂等兜底，不会重跑。
"""

from __future__ import annotations

import uuid

from ..storage.base import ApprovalRecord


class ApprovalNotFound(Exception):
    pass


class ApprovalConflict(Exception):
    pass


class ApprovalService:
    def __init__(self, store, timeout_minutes: int = 30) -> None:
        self.store = store
        self.timeout_minutes = timeout_minutes

    async def request(self, run_id: str, step_index: int, tool_name: str,
                      args: dict) -> tuple[ApprovalRecord, bool]:
        return await self.store.create_or_get(run_id, step_index, tool_name, args)

    async def get(self, approval_id: str) -> ApprovalRecord:
        record = await self.store.get(approval_id)
        if record is None:
            raise ApprovalNotFound(f"审批单不存在：{approval_id}")
        return record

    async def decide(self, approval_id: str, approved: bool, by: str) -> ApprovalRecord:
        record = await self.get(approval_id)
        if record.status != "PENDING":
            raise ApprovalConflict(f"审批单已处理：{record.status}")
        updated = await self.store.decide(approval_id, approved, by or "unknown")
        if not updated:
            raise ApprovalConflict("审批单已被其他请求处理")
        return await self.get(approval_id)

    async def pending(self, tenant_id: int) -> list[ApprovalRecord]:
        return await self.store.list_pending(tenant_id)

    async def list_expired(self, limit: int = 50) -> list[ApprovalRecord]:
        """超过审批时限仍未决策的单据（由后台任务对账收敛）。"""
        return await self.store.list_expired(self.timeout_minutes, limit)

    async def expire(self, approval_id: str) -> bool:
        return await self.store.expire(approval_id)


def new_approval_id() -> str:
    return uuid.uuid4().hex
