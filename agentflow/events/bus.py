"""事件总线：seq 分配 → PG 落库 → Redis 热缓存 → 本地订阅信号。

不变式：同一 run 内 seq 严格单调且唯一（PG 主键 `(run_id, seq)` 兜底），
断线重连只依赖 `Last-Event-ID`，不依赖连接状态。
"""

from __future__ import annotations

import asyncio
import json
import logging
from typing import AsyncIterator

log = logging.getLogger(__name__)

TERMINAL_EVENTS = {"run.finished", "run.failed", "run.rejected", "run.canceled",
                   "run.waiting_approval"}


class EventBus:
    def __init__(self, runs, events, redis=None, hot_limit: int = 500,
                 ttl_seconds: int = 1800) -> None:
        self.runs = runs
        self.events = events
        self.redis = redis
        self.hot_limit = hot_limit
        self.ttl_seconds = ttl_seconds
        self._subs: dict[str, set[asyncio.Queue]] = {}

    # ---------------- 写入 ----------------

    async def emit(self, run_id: str, type_: str, payload: dict | None = None) -> dict:
        seq = await self.runs.next_event_seq(run_id)
        body = payload or {}
        await self.events.append(run_id, seq, type_, body)
        event = {"run_id": run_id, "seq": seq, "type": type_, "payload": body}
        await self._cache_push(event)
        self._signal(run_id)
        return event

    async def _cache_push(self, event: dict) -> None:
        if self.redis is None:
            return
        key = f"run:ev:{event['run_id']}"
        try:
            pipe = self.redis.pipeline()
            pipe.rpush(key, json.dumps(event, ensure_ascii=False, default=str))
            pipe.ltrim(key, -self.hot_limit, -1)
            pipe.expire(key, self.ttl_seconds)
            await pipe.execute()
        except Exception as exc:  # noqa: BLE001
            # 热缓存只是加速层，写失败不能影响 run 本身
            log.warning("事件热缓存写入失败，降级读 PG：%s", exc)

    # ---------------- 读取 ----------------

    async def replay(self, run_id: str, after_seq: int) -> list[dict]:
        hot = await self._read_hot(run_id)
        if hot and hot[0]["seq"] <= after_seq + 1:
            return [e for e in hot if e["seq"] > after_seq]
        return await self.events.list_after(run_id, after_seq)

    async def _read_hot(self, run_id: str) -> list[dict]:
        if self.redis is None:
            return []
        try:
            raw = await self.redis.lrange(f"run:ev:{run_id}", 0, -1)
            return [json.loads(item) for item in raw]
        except Exception as exc:  # noqa: BLE001
            log.warning("事件热缓存读取失败，降级读 PG：%s", exc)
            return []

    # ---------------- 订阅 ----------------

    def _subscribe(self, run_id: str) -> asyncio.Queue:
        queue: asyncio.Queue = asyncio.Queue(maxsize=1)
        self._subs.setdefault(run_id, set()).add(queue)
        return queue

    def _unsubscribe(self, run_id: str, queue: asyncio.Queue) -> None:
        bucket = self._subs.get(run_id)
        if bucket:
            bucket.discard(queue)
            if not bucket:
                self._subs.pop(run_id, None)

    def _signal(self, run_id: str) -> None:
        for queue in list(self._subs.get(run_id, ())):
            try:
                queue.put_nowait(True)
            except asyncio.QueueFull:
                # 慢消费者：只保留一个待办信号，真正的事件从存储补齐
                pass

    async def follow(self, run_id: str, after_seq: int = 0,
                     heartbeat_seconds: float = 15.0) -> AsyncIterator[dict | None]:
        """先补历史再跟随实时；yield None 表示心跳。终止事件后自动结束。"""
        queue = self._subscribe(run_id)
        last_heartbeat = asyncio.get_running_loop().time()
        try:
            while True:
                batch = await self.replay(run_id, after_seq)
                for event in batch:
                    after_seq = max(after_seq, event["seq"])
                    yield event
                    if event["type"] in TERMINAL_EVENTS:
                        return
                try:
                    await asyncio.wait_for(queue.get(), timeout=2.0)
                except asyncio.TimeoutError:
                    now = asyncio.get_running_loop().time()
                    if now - last_heartbeat >= heartbeat_seconds:
                        last_heartbeat = now
                        yield None
        finally:
            self._unsubscribe(run_id, queue)


def format_sse(event: dict) -> str:
    data = json.dumps(event["payload"], ensure_ascii=False, default=str)
    return f"id: {event['seq']}\nevent: {event['type']}\ndata: {data}\n\n"
