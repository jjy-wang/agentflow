from __future__ import annotations

from ..config import Settings
from .base import ApprovalRecord, MemoryItem, RunRecord, Stores, sha256_hex, to_vector_literal
from .local import build_local_stores
from .pg import build_pg_stores


async def build_stores(settings: Settings) -> Stores:
    """按配置选存储后端：pg 为生产默认，local 用于测试与无中间件演示。"""
    if settings.store == "local":
        return build_local_stores()
    return await build_pg_stores(settings.database_url, settings.embedding_dim)


__all__ = [
    "ApprovalRecord",
    "MemoryItem",
    "RunRecord",
    "Stores",
    "build_stores",
    "build_local_stores",
    "sha256_hex",
    "to_vector_literal",
]
