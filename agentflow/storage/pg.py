"""PostgreSQL + pgvector 存储实现。"""

from __future__ import annotations

import logging
import uuid
from pathlib import Path

from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool

from .base import ApprovalRecord, RunRecord, Stores, sha256_hex, to_vector_literal, utcnow

log = logging.getLogger(__name__)
MIGRATION_DIR = Path(__file__).parent / "migrations"


class PgRunStore:
    def __init__(self, pool: AsyncConnectionPool) -> None:
        self.pool = pool

    async def create(self, run_id: str, tenant_id: int, session_id: str | None,
                     query: str, model: str) -> None:
        async with self.pool.connection() as conn:
            await conn.execute(
                "INSERT INTO t_run(id, tenant_id, session_id, query, model, status) "
                "VALUES (%s, %s, %s, %s, %s, 'PENDING')",
                (run_id, tenant_id, session_id, query, model),
            )

    async def get(self, run_id: str) -> RunRecord | None:
        async with self.pool.connection() as conn:
            cur = await conn.execute("SELECT * FROM t_run WHERE id = %s", (run_id,))
            row = await cur.fetchone()
        return RunRecord(**row) if row else None

    async def update_status(self, run_id: str, status: str, error_code: str | None = None) -> None:
        async with self.pool.connection() as conn:
            await conn.execute(
                "UPDATE t_run SET status = %s, error_code = %s, updated_at = now() WHERE id = %s",
                (status, error_code, run_id),
            )

    async def set_state(self, run_id: str, state: dict) -> None:
        async with self.pool.connection() as conn:
            await conn.execute(
                "UPDATE t_run SET state_json = %s, updated_at = now() WHERE id = %s",
                (Jsonb(state), run_id),
            )

    async def add_tokens(self, run_id: str, prompt_tokens: int, completion_tokens: int) -> None:
        async with self.pool.connection() as conn:
            await conn.execute(
                "UPDATE t_run SET prompt_tokens = prompt_tokens + %s, "
                "completion_tokens = completion_tokens + %s, updated_at = now() WHERE id = %s",
                (prompt_tokens, completion_tokens, run_id),
            )

    async def next_event_seq(self, run_id: str) -> int:
        """事件序号用行级自增分配，保证 (run_id, seq) 唯一且单调。"""
        async with self.pool.connection() as conn:
            cur = await conn.execute(
                "UPDATE t_run SET event_seq = event_seq + 1, updated_at = now() "
                "WHERE id = %s RETURNING event_seq",
                (run_id,),
            )
            row = await cur.fetchone()
        if not row:
            raise KeyError(f"run 不存在：{run_id}")
        return int(row["event_seq"])


class PgEventStore:
    def __init__(self, pool: AsyncConnectionPool) -> None:
        self.pool = pool

    async def append(self, run_id: str, seq: int, type_: str, payload: dict) -> None:
        async with self.pool.connection() as conn:
            await conn.execute(
                "INSERT INTO t_run_event(run_id, seq, type, payload) VALUES (%s, %s, %s, %s) "
                "ON CONFLICT (run_id, seq) DO NOTHING",
                (run_id, seq, type_, Jsonb(payload)),
            )

    async def list_after(self, run_id: str, after_seq: int, limit: int = 500) -> list[dict]:
        async with self.pool.connection() as conn:
            cur = await conn.execute(
                "SELECT run_id, seq, type, payload, created_at FROM t_run_event "
                "WHERE run_id = %s AND seq > %s ORDER BY seq LIMIT %s",
                (run_id, after_seq, limit),
            )
            rows = await cur.fetchall()
        return [
            {"run_id": r["run_id"], "seq": r["seq"], "type": r["type"],
             "payload": r["payload"], "created_at": r["created_at"].isoformat()}
            for r in rows
        ]


class PgInvocationStore:
    def __init__(self, pool: AsyncConnectionPool) -> None:
        self.pool = pool

    async def get(self, run_id: str, tool_call_id: str) -> dict | None:
        async with self.pool.connection() as conn:
            cur = await conn.execute(
                "SELECT result FROM t_tool_invocation WHERE run_id = %s AND tool_call_id = %s",
                (run_id, tool_call_id),
            )
            row = await cur.fetchone()
        return row["result"] if row else None

    async def put_if_absent(self, run_id: str, tool_call_id: str, tool_name: str,
                            result: dict) -> bool:
        async with self.pool.connection() as conn:
            cur = await conn.execute(
                "INSERT INTO t_tool_invocation(run_id, tool_call_id, tool_name, result) "
                "VALUES (%s, %s, %s, %s) ON CONFLICT (run_id, tool_call_id) DO NOTHING",
                (run_id, tool_call_id, tool_name, Jsonb(result)),
            )
            return cur.rowcount > 0


class PgApprovalStore:
    def __init__(self, pool: AsyncConnectionPool) -> None:
        self.pool = pool

    async def create_or_get(self, run_id: str, step_index: int, tool_name: str,
                            args: dict) -> tuple[ApprovalRecord, bool]:
        """(run_id, step_index) 唯一：节点重跑或客户端重试都复用同一张审批单。"""
        async with self.pool.connection() as conn:
            approval_id = uuid.uuid4().hex
            cur = await conn.execute(
                "INSERT INTO t_approval(id, run_id, step_index, tool_name, args) "
                "VALUES (%s, %s, %s, %s, %s) ON CONFLICT (run_id, step_index) DO NOTHING "
                "RETURNING *",
                (approval_id, run_id, step_index, tool_name, Jsonb(args)),
            )
            row = await cur.fetchone()
            created = row is not None
            if row is None:
                cur = await conn.execute(
                    "SELECT * FROM t_approval WHERE run_id = %s AND step_index = %s",
                    (run_id, step_index),
                )
                row = await cur.fetchone()
        record = ApprovalRecord(
            id=row["id"], run_id=row["run_id"], step_index=row["step_index"],
            tool_name=row["tool_name"], args=row["args"], status=row["status"],
            decided_by=row["decided_by"], created_at=row["created_at"],
            decided_at=row["decided_at"],
        )
        return record, created

    async def get(self, approval_id: str) -> ApprovalRecord | None:
        async with self.pool.connection() as conn:
            cur = await conn.execute("SELECT * FROM t_approval WHERE id = %s", (approval_id,))
            row = await cur.fetchone()
        if not row:
            return None
        return ApprovalRecord(
            id=row["id"], run_id=row["run_id"], step_index=row["step_index"],
            tool_name=row["tool_name"], args=row["args"], status=row["status"],
            decided_by=row["decided_by"], created_at=row["created_at"],
            decided_at=row["decided_at"],
        )

    async def get_by_run(self, run_id: str) -> ApprovalRecord | None:
        async with self.pool.connection() as conn:
            cur = await conn.execute(
                "SELECT * FROM t_approval WHERE run_id = %s ORDER BY created_at DESC LIMIT 1",
                (run_id,),
            )
            row = await cur.fetchone()
        if not row:
            return None
        return ApprovalRecord(
            id=row["id"], run_id=row["run_id"], step_index=row["step_index"],
            tool_name=row["tool_name"], args=row["args"], status=row["status"],
            decided_by=row["decided_by"], created_at=row["created_at"],
            decided_at=row["decided_at"],
        )

    async def decide(self, approval_id: str, approved: bool, by: str) -> bool:
        """CAS：PENDING 才能被改，天然幂等且防并发重复审批。"""
        status = "APPROVED" if approved else "REJECTED"
        async with self.pool.connection() as conn:
            cur = await conn.execute(
                "UPDATE t_approval SET status = %s, decided_by = %s, decided_at = now() "
                "WHERE id = %s AND status = 'PENDING'",
                (status, by, approval_id),
            )
            return cur.rowcount > 0

    async def expire(self, approval_id: str) -> bool:
        async with self.pool.connection() as conn:
            cur = await conn.execute(
                "UPDATE t_approval SET status = 'EXPIRED', decided_at = now() "
                "WHERE id = %s AND status = 'PENDING'",
                (approval_id,),
            )
            return cur.rowcount > 0

    async def list_expired(self, timeout_minutes: int, limit: int = 50) -> list[ApprovalRecord]:
        async with self.pool.connection() as conn:
            cur = await conn.execute(
                "SELECT * FROM t_approval WHERE status = 'PENDING' "
                "AND created_at < now() - make_interval(mins => %s) "
                "ORDER BY created_at LIMIT %s",
                (timeout_minutes, limit),
            )
            rows = await cur.fetchall()
        return [
            ApprovalRecord(
                id=r["id"], run_id=r["run_id"], step_index=r["step_index"],
                tool_name=r["tool_name"], args=r["args"], status=r["status"],
                decided_by=r["decided_by"], created_at=r["created_at"], decided_at=r["decided_at"],
            )
            for r in rows
        ]

    async def list_pending(self, tenant_id: int) -> list[ApprovalRecord]:
        async with self.pool.connection() as conn:
            cur = await conn.execute(
                "SELECT a.* FROM t_approval a JOIN t_run r ON r.id = a.run_id "
                "WHERE a.status = 'PENDING' AND r.tenant_id = %s ORDER BY a.created_at",
                (tenant_id,),
            )
            rows = await cur.fetchall()
        return [
            ApprovalRecord(
                id=r["id"], run_id=r["run_id"], step_index=r["step_index"],
                tool_name=r["tool_name"], args=r["args"], status=r["status"],
                decided_by=r["decided_by"], created_at=r["created_at"], decided_at=r["decided_at"],
            )
            for r in rows
        ]


class PgMemoryStore:
    def __init__(self, pool: AsyncConnectionPool) -> None:
        self.pool = pool

    async def upsert(self, tenant_id: int, session_id: str | None, content: str,
                     embedding: list[float], weight: float) -> bool:
        async with self.pool.connection() as conn:
            cur = await conn.execute(
                "INSERT INTO t_memory(tenant_id, session_id, content, content_hash, embedding, weight) "
                "VALUES (%s, %s, %s, %s, %s::vector, %s) "
                "ON CONFLICT (tenant_id, content_hash) DO NOTHING",
                (tenant_id, session_id, content, sha256_hex(content),
                 to_vector_literal(embedding), weight),
            )
            return cur.rowcount > 0

    async def vector_search(self, tenant_id: int, embedding: list[float],
                            limit: int) -> list[dict]:
        vec = to_vector_literal(embedding)
        async with self.pool.connection() as conn:
            cur = await conn.execute(
                "SELECT id, content, weight, "
                "EXTRACT(EPOCH FROM (now() - created_at)) / 86400.0 AS age_days, "
                "1 - (embedding <=> %s::vector) AS similarity "
                "FROM t_memory WHERE tenant_id = %s AND embedding IS NOT NULL "
                "ORDER BY embedding <=> %s::vector LIMIT %s",
                (vec, tenant_id, vec, limit),
            )
            return [dict(r) for r in await cur.fetchall()]

    async def keyword_search(self, tenant_id: int, keywords: list[str],
                             limit: int) -> list[dict]:
        usable = [k for k in keywords if k and k.strip()]
        if not usable:
            return []
        where = " OR ".join(["content ILIKE %s"] * len(usable))
        params: list = [tenant_id] + [f"%{_escape_like(k)}%" for k in usable] + [limit]
        async with self.pool.connection() as conn:
            cur = await conn.execute(
                "SELECT id, content, weight, "
                "EXTRACT(EPOCH FROM (now() - created_at)) / 86400.0 AS age_days "
                f"FROM t_memory WHERE tenant_id = %s AND ({where}) "
                "ORDER BY created_at DESC LIMIT %s",
                tuple(params),
            )
            rows = [dict(r) for r in await cur.fetchall()]
        for row in rows:
            content = (row.get("content") or "").lower()
            hits = sum(1 for k in usable if k.lower() in content)
            row["similarity"] = hits / len(usable)
        return rows

    async def count(self, tenant_id: int) -> int:
        async with self.pool.connection() as conn:
            cur = await conn.execute("SELECT count(*) AS c FROM t_memory WHERE tenant_id = %s",
                                     (tenant_id,))
            row = await cur.fetchone()
        return int(row["c"])


def _escape_like(raw: str) -> str:
    return raw.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


async def migrate(pool: AsyncConnectionPool, dim: int) -> None:
    async with pool.connection() as conn:
        await conn.execute(
            "CREATE TABLE IF NOT EXISTS t_schema_migration("
            "name TEXT PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT now())"
        )
        await conn.execute("CREATE EXTENSION IF NOT EXISTS vector")
        cur = await conn.execute("SELECT name FROM t_schema_migration")
        applied = {r["name"] for r in await cur.fetchall()}
        for path in sorted(MIGRATION_DIR.glob("*.sql")):
            if path.name in applied:
                continue
            sql = path.read_text(encoding="utf-8").replace("{dim}", str(dim))
            for statement in [s.strip() for s in sql.split(";") if s.strip()]:
                await conn.execute(statement)
            await conn.execute("INSERT INTO t_schema_migration(name) VALUES (%s)", (path.name,))
            log.info("migration applied: %s", path.name)
        # 可选索引：pg_trgm 缺失或无权限时降级，不阻断启动
        for statement in (
            "CREATE EXTENSION IF NOT EXISTS pg_trgm",
            "CREATE INDEX IF NOT EXISTS idx_memory_trgm ON t_memory USING gin (content gin_trgm_ops)",
            "CREATE INDEX IF NOT EXISTS idx_memory_hnsw ON t_memory "
            "USING hnsw (embedding vector_cosine_ops)",
        ):
            try:
                await conn.execute(statement)
            except Exception as exc:  # noqa: BLE001
                log.warning("可选索引创建失败（降级为顺序扫描）：%s", exc)


async def build_pg_stores(database_url: str, dim: int, pool_size: int = 10) -> Stores:
    pool = AsyncConnectionPool(
        conninfo=database_url,
        min_size=1,
        max_size=pool_size,
        open=False,
        kwargs={"autocommit": True, "row_factory": dict_row},
    )
    await pool.open(wait=True, timeout=15)
    await migrate(pool, dim)

    async def _close() -> None:
        await pool.close()

    return Stores(
        runs=PgRunStore(pool),
        events=PgEventStore(pool),
        invocations=PgInvocationStore(pool),
        approvals=PgApprovalStore(pool),
        memories=PgMemoryStore(pool),
        closers=[_close],
    )


__all__ = ["build_pg_stores", "migrate", "utcnow"]
