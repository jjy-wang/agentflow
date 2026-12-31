"""HTTP 层幂等：客户端重试同一个 Idempotency-Key 只会创建一次 run。

语义与 Stripe / 大厂网关一致：
- 首次请求：占位成功 → 正常创建 run；
- 重复请求：直接返回首次创建的 run（状态按当前进度返回，不重复执行）；
- 并发重复：占位失败但还读不到 runId → 返回 409 "处理中"，让客户端稍后重试。
"""

from __future__ import annotations

import time


class IdempotencyStore:
    def __init__(self, redis=None, ttl_seconds: int = 86_400) -> None:
        self.redis = redis
        self.ttl = ttl_seconds
        self._local: dict[str, tuple[str, float]] = {}

    @staticmethod
    def _key(tenant_id: int, key: str) -> str:
        return f"idem:{tenant_id}:{key}"

    async def begin(self, tenant_id: int, key: str, run_id: str) -> tuple[str, str | None]:
        """返回 (状态, runId)。状态：new / exists / inflight。"""
        storage_key = self._key(tenant_id, key)
        if self.redis is not None:
            try:
                created = await self.redis.set(storage_key, run_id, nx=True, ex=self.ttl)
                if created:
                    return "new", run_id
                existing = await self.redis.get(storage_key)
                return ("exists", existing) if existing else ("inflight", None)
            except Exception:  # noqa: BLE001
                pass
        now = time.monotonic()
        entry = self._local.get(storage_key)
        if entry and entry[1] > now:
            return "exists", entry[0]
        self._local[storage_key] = (run_id, now + self.ttl)
        return "new", run_id

    async def release(self, tenant_id: int, key: str) -> None:
        """创建失败时释放占位，允许客户端用同一 key 重试。"""
        storage_key = self._key(tenant_id, key)
        if self.redis is not None:
            try:
                await self.redis.delete(storage_key)
            except Exception:  # noqa: BLE001
                pass
        self._local.pop(storage_key, None)

    def reset(self) -> None:
        self._local.clear()
