"""租户级令牌桶限流：Redis 保证多实例共享配额，无 Redis 时退化为进程内桶。"""

from __future__ import annotations

import asyncio
import time

_LUA = """
local key = KEYS[1]
local cap = tonumber(ARGV[1])
local rate = tonumber(ARGV[2])
local now = tonumber(ARGV[3])
local cost = tonumber(ARGV[4])
local data = redis.call('HMGET', key, 'tokens', 'ts')
local tokens = tonumber(data[1])
local ts = tonumber(data[2])
if tokens == nil then
  tokens = cap
  ts = now
end
tokens = math.min(cap, tokens + math.max(0, now - ts) * rate)
local allowed = 0
if tokens >= cost then
  tokens = tokens - cost
  allowed = 1
end
redis.call('HMSET', key, 'tokens', tokens, 'ts', now)
redis.call('EXPIRE', key, 120)
return {allowed, tostring(tokens)}
"""


class QuotaLimiter:
    def __init__(self, redis=None, per_minute: int = 0) -> None:
        self.redis = redis
        self.per_minute = per_minute
        self.capacity = float(per_minute)
        self.rate = per_minute / 60.0
        self._local: dict[int, tuple[float, float]] = {}
        self._lock = asyncio.Lock()
        self._script = None

    @property
    def enabled(self) -> bool:
        return self.per_minute > 0

    async def acquire(self, tenant_id: int, cost: int = 1) -> tuple[bool, float]:
        """返回 (是否放行, 建议重试秒数)。未开启限流时永远放行。"""
        if not self.enabled:
            return True, 0.0
        if self.redis is not None:
            try:
                return await self._acquire_redis(tenant_id, cost)
            except Exception:  # noqa: BLE001
                # Redis 故障不能把业务打死：降级为进程内桶
                pass
        return await self._acquire_local(tenant_id, cost)

    async def _acquire_redis(self, tenant_id: int, cost: int) -> tuple[bool, float]:
        if self._script is None:
            self._script = self.redis.register_script(_LUA)
        allowed, tokens = await self._script(
            keys=[f"quota:{tenant_id}"],
            args=[self.capacity, self.rate, time.time(), cost],
        )
        if int(allowed) == 1:
            return True, 0.0
        missing = max(0.0, cost - float(tokens))
        return False, round(missing / self.rate, 3) if self.rate else 1.0

    async def _acquire_local(self, tenant_id: int, cost: int) -> tuple[bool, float]:
        async with self._lock:
            now = time.monotonic()
            tokens, ts = self._local.get(tenant_id, (self.capacity, now))
            tokens = min(self.capacity, tokens + max(0.0, now - ts) * self.rate)
            if tokens >= cost:
                self._local[tenant_id] = (tokens - cost, now)
                return True, 0.0
            self._local[tenant_id] = (tokens, now)
            missing = max(0.0, cost - tokens)
            return False, round(missing / self.rate, 3) if self.rate else 1.0

    def reset(self) -> None:
        self._local.clear()
