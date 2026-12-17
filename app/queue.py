"""Queue abstractions for immediate webhook delivery and delayed retries."""

import time
from collections import deque
from collections.abc import Sequence
from typing import Protocol

import redis


class DeliveryQueue(Protocol):
    """Queue interface shared by Redis production queue and in-memory test queue."""

    def enqueue(self, delivery_id: str) -> None:
        """Push a delivery ID for immediate processing."""

    def enqueue_many(self, delivery_ids: Sequence[str]) -> None:
        """Push multiple delivery IDs in one batch."""

    def schedule_retry(self, delivery_id: str, run_at_epoch: float) -> None:
        """Schedule a delivery ID to run at or after `run_at_epoch`."""

    def promote_due_retries(self, now_epoch: float | None = None) -> int:
        """Move any due scheduled retries into the immediate queue."""

    def pop(self, timeout_seconds: int = 1) -> str | None:
        """Pop the next delivery ID or return None on timeout."""


# Atomically move due retry IDs from the sorted set into the ready list.
_PROMOTE_LUA = """
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, 100)
if #due == 0 then
    return 0
end
for _, id in ipairs(due) do
    redis.call('ZREM', KEYS[1], id)
    redis.call('RPUSH', KEYS[2], id)
end
return #due
"""


class RedisDeliveryQueue:
    """Redis-backed queue using a List for ready jobs and a ZSET for delayed retries."""

    def __init__(self, redis_url: str, queue_key: str = "webhook:queue", retry_zset_key: str = "webhook:retries"):
        self.client = redis.Redis.from_url(redis_url, decode_responses=True)
        self.queue_key = queue_key
        self.retry_zset_key = retry_zset_key
        self._promote_script = self.client.register_script(_PROMOTE_LUA)

    def enqueue(self, delivery_id: str) -> None:
        self.client.rpush(self.queue_key, delivery_id)

    def enqueue_many(self, delivery_ids: Sequence[str]) -> None:
        if not delivery_ids:
            return
        with self.client.pipeline(transaction=False) as pipe:
            pipe.rpush(self.queue_key, *delivery_ids)
            pipe.execute()

    def schedule_retry(self, delivery_id: str, run_at_epoch: float) -> None:
        self.client.zadd(self.retry_zset_key, {delivery_id: run_at_epoch})

    def promote_due_retries(self, now_epoch: float | None = None) -> int:
        now = time.time() if now_epoch is None else now_epoch
        return int(self._promote_script(keys=[self.retry_zset_key, self.queue_key], args=[now]))

    def pop(self, timeout_seconds: int = 1) -> str | None:
        item = self.client.blpop(self.queue_key, timeout=timeout_seconds)
        if item is None:
            return None
        return str(item[1])


class InMemoryDeliveryQueue:
    """Lightweight in-memory queue for deterministic unit and integration tests."""

    def __init__(self) -> None:
        self.ready: deque[str] = deque()
        self.delayed: list[tuple[float, str]] = []

    def enqueue(self, delivery_id: str) -> None:
        self.ready.append(delivery_id)

    def enqueue_many(self, delivery_ids: Sequence[str]) -> None:
        self.ready.extend(delivery_ids)

    def schedule_retry(self, delivery_id: str, run_at_epoch: float) -> None:
        self.delayed.append((run_at_epoch, delivery_id))

    def promote_due_retries(self, now_epoch: float | None = None) -> int:
        now = time.time() if now_epoch is None else now_epoch
        due = [item for item in self.delayed if item[0] <= now]
        if not due:
            return 0
        self.delayed = [item for item in self.delayed if item[0] > now]
        for _, delivery_id in sorted(due, key=lambda pair: pair[0]):
            self.ready.append(delivery_id)
        return len(due)

    def pop(self, timeout_seconds: int = 1) -> str | None:
        if not self.ready:
            return None
        return self.ready.popleft()
