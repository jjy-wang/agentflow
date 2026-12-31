"""HTTP 层：同步执行、SSE 流式、断线回放、审批接口。"""

from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any, AsyncIterator

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi.responses import StreamingResponse
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool
from pydantic import BaseModel, Field

from ..agent.graph import GraphDeps, build_graph
from ..agent.runtime import AgentRuntime, RunNotFound
from ..approval import ApprovalConflict, ApprovalNotFound, ApprovalService
from ..config import Settings, get_settings
from ..events import EventBus, format_sse
from ..llm import build_chat_model, build_embedder
from ..memory import MemoryService
from ..query import normalize_query
from ..storage import RunRecord, Stores, build_stores
from ..tools import ToolExecutor, build_registry

log = logging.getLogger(__name__)


@dataclass
class AppContext:
    settings: Settings
    stores: Stores
    bus: EventBus
    runtime: AgentRuntime
    approvals: ApprovalService
    registry: Any
    redis: Any = None


class RunRequest(BaseModel):
    query: str = Field(..., min_length=1, description="用户输入")
    session_id: str | None = Field(None, description="多轮会话 ID")
    model: str | None = Field(None, description="覆盖默认模型")


class DecisionRequest(BaseModel):
    by: str = Field("unknown", description="审批人标识")


def _view(record: RunRecord) -> dict[str, Any]:
    state = record.state_json or {}
    return {
        "run_id": record.id,
        "status": record.status,
        "answer": state.get("answer"),
        "steps": state.get("steps", 0),
        "tool_calls": state.get("toolCalls", 0),
        "tokens": state.get("tokens", 0),
        "prompt_prefix": state.get("promptPrefix"),
        "error_code": record.error_code,
        "approval_id": state.get("approvalId"),
    }


async def _build_checkpointer(settings: Settings, stores: Stores):
    if settings.store == "pg":
        from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver

        pool = AsyncConnectionPool(
            conninfo=settings.database_url, min_size=1, max_size=5, open=False,
            kwargs={"autocommit": True, "row_factory": dict_row},
        )
        await pool.open(wait=True, timeout=15)
        saver = AsyncPostgresSaver(pool)
        await saver.setup()

        async def _close() -> None:
            await pool.close()

        stores.closers.append(_close)
        return saver

    from langgraph.checkpoint.memory import MemorySaver

    return MemorySaver()


async def _build_redis(settings: Settings):
    if not settings.redis_url:
        return None
    try:
        from redis.asyncio import from_url

        client = from_url(settings.redis_url, decode_responses=True)
        await client.ping()
        return client
    except Exception as exc:  # noqa: BLE001
        # Redis 只承载热缓存，不可用时降级读 PG，不影响正确性
        log.warning("Redis 不可用，事件热缓存降级：%s", exc)
        return None


def create_app(settings: Settings | None = None) -> FastAPI:
    base_settings = settings or get_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        cfg = base_settings
        stores = await build_stores(cfg)
        redis = await _build_redis(cfg)
        bus = EventBus(stores.runs, stores.events, redis,
                       hot_limit=cfg.event_hot_limit, ttl_seconds=cfg.event_ttl_seconds)
        memory = MemoryService(stores.memories, build_embedder(cfg), cfg)
        registry = build_registry()
        model = build_chat_model(cfg)
        executor = ToolExecutor(registry, stores.invocations, bus,
                                max_concurrency=cfg.tool_max_concurrency,
                                timeout_s=cfg.tool_timeout_s)
        approvals = ApprovalService(stores.approvals, cfg.approval_timeout_minutes)
        checkpointer = await _build_checkpointer(cfg, stores)
        deps = GraphDeps(settings=cfg, model=model, registry=registry, executor=executor,
                         bus=bus, runs=stores.runs, approvals=approvals,
                         memory=memory, checkpointer=checkpointer)
        graph = build_graph(deps)
        runtime = AgentRuntime(deps, graph, cfg, approvals)
        app.state.ctx = AppContext(settings=cfg, stores=stores, bus=bus, runtime=runtime,
                                   approvals=approvals, registry=registry, redis=redis)
        try:
            yield
        finally:
            await stores.close()
            if redis is not None:
                await redis.aclose()

    app = FastAPI(title=base_settings.app_name, version="0.1.0", lifespan=lifespan)

    def ctx_of(request: Request) -> AppContext:
        return request.app.state.ctx

    async def tenant_of(request: Request, x_api_key: str | None = Header(default=None)) -> int:
        mapping = ctx_of(request).settings.api_key_map
        if not x_api_key or x_api_key not in mapping:
            raise HTTPException(status_code=401, detail="无效的 X-Api-Key")
        return mapping[x_api_key]

    # ---------------- 运行 ----------------

    @app.post("/v1/agent/runs")
    async def create_run(body: RunRequest, request: Request,
                         tenant: int = Depends(tenant_of)) -> dict:
        ctx = ctx_of(request)
        query = normalize_query(body.query)
        if not query:
            raise HTTPException(status_code=400, detail="query 不能为空")
        record = await ctx.runtime.run_sync(tenant, body.session_id, query, body.model)
        return _view(record)

    @app.post("/v1/agent/runs/stream")
    async def stream_run(body: RunRequest, request: Request,
                         tenant: int = Depends(tenant_of)) -> StreamingResponse:
        ctx = ctx_of(request)
        query = normalize_query(body.query)
        if not query:
            raise HTTPException(status_code=400, detail="query 不能为空")
        run_id = await ctx.runtime.start_background(tenant, body.session_id, query, body.model)

        async def gen() -> AsyncIterator[str]:
            async for event in ctx.bus.follow(run_id, 0):
                yield ": ping\n\n" if event is None else format_sse(event)

        return StreamingResponse(
            gen(), media_type="text/event-stream",
            headers={"X-Run-Id": run_id, "Cache-Control": "no-cache",
                     "X-Accel-Buffering": "no", "Connection": "keep-alive"},
        )

    @app.get("/v1/agent/runs/{run_id}")
    async def get_run(run_id: str, request: Request, tenant: int = Depends(tenant_of)) -> dict:
        ctx = ctx_of(request)
        try:
            record = await ctx.runtime.get(run_id)
        except RunNotFound as exc:
            raise HTTPException(status_code=404, detail="run 不存在") from exc
        if record.tenant_id != tenant:
            raise HTTPException(status_code=404, detail="run 不存在")
        return _view(record)

    @app.get("/v1/agent/runs/{run_id}/events")
    async def replay_events(run_id: str, request: Request, tenant: int = Depends(tenant_of),
                            last_event_id: str | None = Header(default=None, alias="Last-Event-ID"),
                            after: int | None = Query(default=None)) -> StreamingResponse:
        ctx = ctx_of(request)
        try:
            record = await ctx.runtime.get(run_id)
        except RunNotFound as exc:
            raise HTTPException(status_code=404, detail="run 不存在") from exc
        if record.tenant_id != tenant:
            raise HTTPException(status_code=404, detail="run 不存在")
        after_seq = after if after is not None else (int(last_event_id) if last_event_id else 0)

        async def gen() -> AsyncIterator[str]:
            async for event in ctx.bus.follow(run_id, after_seq):
                yield ": ping\n\n" if event is None else format_sse(event)

        return StreamingResponse(gen(), media_type="text/event-stream",
                                 headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})

    # ---------------- 审批 ----------------

    @app.get("/v1/agent/approvals")
    async def list_approvals(request: Request, tenant: int = Depends(tenant_of)) -> list[dict]:
        ctx = ctx_of(request)
        records = await ctx.approvals.pending(tenant)
        return [
            {"approval_id": record.id, "run_id": record.run_id, "step": record.step_index,
             "tool": record.tool_name, "args": record.args, "status": record.status,
             "created_at": record.created_at.isoformat()}
            for record in records
        ]

    async def _decide(request: Request, approval_id: str, approved: bool, by: str) -> dict:
        ctx = ctx_of(request)
        try:
            record = await ctx.approvals.get(approval_id)
        except ApprovalNotFound as exc:
            raise HTTPException(status_code=404, detail="审批单不存在") from exc
        try:
            run = await ctx.runtime.get(record.run_id)
        except RunNotFound as exc:
            raise HTTPException(status_code=404, detail="run 不存在") from exc
        try:
            run_id, status = await ctx.runtime.decide(approval_id, approved, by)
        except ApprovalConflict as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        return {"approval_id": approval_id, "run_id": run_id, "status": status}

    @app.get("/v1/agent/runs/{run_id}/approval")
    async def run_approval(run_id: str, request: Request, tenant: int = Depends(tenant_of)) -> dict:
        ctx = ctx_of(request)
        record = await ctx.approvals.store.get_by_run(run_id)
        if record is None:
            raise HTTPException(status_code=404, detail="该 run 没有审批单")
        return {"approval_id": record.id, "run_id": record.run_id, "tool": record.tool_name,
                "args": record.args, "status": record.status}

    @app.post("/v1/agent/approvals/{approval_id}/approve")
    async def approve(approval_id: str, body: DecisionRequest, request: Request,
                      tenant: int = Depends(tenant_of)) -> dict:
        ctx = ctx_of(request)
        record = await ctx.approvals.get(approval_id)
        run = await ctx.runtime.get(record.run_id)
        if run.tenant_id != tenant:
            raise HTTPException(status_code=404, detail="审批单不存在")
        return await _decide(request, approval_id, True, body.by)

    @app.post("/v1/agent/approvals/{approval_id}/reject")
    async def reject(approval_id: str, body: DecisionRequest, request: Request,
                     tenant: int = Depends(tenant_of)) -> dict:
        ctx = ctx_of(request)
        record = await ctx.approvals.get(approval_id)
        run = await ctx.runtime.get(record.run_id)
        if run.tenant_id != tenant:
            raise HTTPException(status_code=404, detail="审批单不存在")
        return await _decide(request, approval_id, False, body.by)

    # ---------------- 其他 ----------------

    @app.get("/v1/agent/tools")
    async def list_tools(request: Request, tenant: int = Depends(tenant_of)) -> list[dict]:
        ctx = ctx_of(request)
        return [{"name": spec.name, "risk": spec.risk,
                 "parameters": spec.parameters()}
                for spec in sorted(ctx.registry.specs(), key=lambda item: item.name)]

    @app.get("/healthz")
    async def healthz() -> dict:
        return {"status": "ok", "store": base_settings.store}

    return app


app = create_app()
