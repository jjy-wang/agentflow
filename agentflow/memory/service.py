"""长期记忆服务：写入去重、向量召回、关键词兜底、开跑前预检索。"""

from __future__ import annotations

import logging

from ..config import Settings
from ..storage.base import MemoryItem
from .recall import keyword_terms, rank_and_filter, render_memory_block

log = logging.getLogger(__name__)


class MemoryService:
    def __init__(self, store, embedder, settings: Settings) -> None:
        self.store = store
        self.embedder = embedder
        self.settings = settings

    async def write(self, tenant_id: int, session_id: str | None, content: str,
                    tags: list[str] | None = None, weight: float = 1.0) -> bool:
        text = (content or "").strip()
        if not text:
            return False
        if tags:
            text = text + " " + " ".join(f"#{tag}" for tag in tags)
        vector = await self.embedder.aembed(text)
        return await self.store.upsert(tenant_id, session_id, text, vector, weight)

    async def recall(self, tenant_id: int, query: str, top_k: int | None = None) -> list[MemoryItem]:
        limit = top_k or self.settings.recall_top_k
        window = max(limit, limit * max(1, self.settings.candidate_multiplier))
        try:
            vector = await self.embedder.aembed(query)
            rows = await self.store.vector_search(tenant_id, vector, window)
        except Exception as exc:  # noqa: BLE001
            # 向量库故障降级为"无记忆"，不阻断 run
            log.warning("向量召回失败，降级为空记忆：%s", exc)
            return []

        items = rank_and_filter(rows, limit, self.settings.recall_threshold,
                                self.settings.weight_lambda)
        if items or not self.settings.keyword_fallback:
            return items

        # 向量颗粒无收时的字面兜底：短 query / 口语化表述常落在阈值之外
        terms = keyword_terms(query)
        if not terms:
            return []
        try:
            fallback_rows = await self.store.keyword_search(tenant_id, terms, limit * 2)
        except Exception as exc:  # noqa: BLE001
            log.warning("关键词兜底召回失败，降级为空记忆：%s", exc)
            return []
        # 阈值传 0：字面命中本身就是召回依据，不再用向量阈值二次过滤
        return rank_and_filter(fallback_rows, limit, 0.0, self.settings.weight_lambda)

    async def pre_retrieve(self, tenant_id: int, query: str, top_k: int) -> str:
        if top_k <= 0:
            return ""
        return render_memory_block(await self.recall(tenant_id, query, top_k))


def build_memory_service(store, settings: Settings):
    from ..llm.embedder import build_embedder

    return MemoryService(store, build_embedder(settings), settings)
