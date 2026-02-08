from __future__ import annotations

import asyncio
import math
from collections import deque
from dataclasses import dataclass
from typing import Deque, Optional


@dataclass
class AIMDConfig:
    target_p95_ms: float
    control_interval_sec: float
    min_limit: int
    max_limit: int
    beta: float


class LatencyTracker:
    def __init__(self, max_samples: int = 1000) -> None:
        # Keep a rolling window of latency samples for percentile calculations.
        self._samples: Deque[float] = deque(maxlen=max_samples)

    def add(self, value_ms: float) -> None:
        # Record a new latency sample in milliseconds.
        self._samples.append(value_ms)

    def p95(self) -> Optional[float]:
        # Compute the 95th percentile from the stored samples.
        if not self._samples:
            return None
        ordered = sorted(self._samples)
        idx = math.ceil(0.95 * len(ordered)) - 1
        idx = max(0, min(idx, len(ordered) - 1))
        return ordered[idx]


class AsyncLimiter:
    def __init__(self, limit: int) -> None:
        # Limit is the maximum number of concurrent in-flight requests.
        self._limit = max(1, limit)
        self._in_flight = 0
        self._waiters = 0
        self._cond = asyncio.Condition()

    def limit(self) -> int:
        # Return the current concurrency limit.
        return self._limit

    def in_flight(self) -> int:
        # Return the current number of in-flight requests.
        return self._in_flight

    def queue_depth(self) -> int:
        # Return the number of requests waiting for a slot.
        return self._waiters

    async def acquire(self) -> None:
        # Wait until a concurrency slot is available, then take it.
        async with self._cond:
            while self._in_flight >= self._limit:
                self._waiters += 1
                try:
                    await self._cond.wait()
                finally:
                    self._waiters -= 1
            self._in_flight += 1

    async def release(self) -> None:
        # Release a slot and wake a waiting request if any.
        async with self._cond:
            self._in_flight = max(0, self._in_flight - 1)
            self._cond.notify()

    async def set_limit(self, new_limit: int) -> None:
        # Adjust the concurrency limit and notify waiters.
        async with self._cond:
            self._limit = max(1, new_limit)
            self._cond.notify_all()


class AIMDController:
    def __init__(
        self,
        limiter: AsyncLimiter,
        tracker: LatencyTracker,
        config: AIMDConfig,
        queue_soft_limit: int,
    ) -> None:
        # Controller adapts concurrency based on latency and queue depth.
        self._limiter = limiter
        self._tracker = tracker
        self._config = config
        self._queue_soft_limit = queue_soft_limit
        self._running = False

    async def run(self) -> None:
        # Periodically adjust the limiter using AIMD rules.
        self._running = True
        while self._running:
            await asyncio.sleep(self._config.control_interval_sec)
            p95 = self._tracker.p95()
            queue_depth = self._limiter.queue_depth()
            current = self._limiter.limit()

            if p95 is None:
                continue

            if p95 <= self._config.target_p95_ms and queue_depth <= self._queue_soft_limit:
                next_limit = min(self._config.max_limit, current + 1)
            else:
                next_limit = max(
                    self._config.min_limit, int(math.floor(current * self._config.beta))
                )

            if next_limit != current:
                await self._limiter.set_limit(next_limit)

    def stop(self) -> None:
        # Signal the controller loop to exit.
        self._running = False
