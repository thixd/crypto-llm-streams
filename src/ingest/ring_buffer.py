from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from typing import Deque, Iterable, Tuple


@dataclass
class TradeStats:
    count: int
    volume: float
    vwap: float | None
    last_price: float | None
    last_size: float | None
    first_price: float | None


class TradeRingBuffer:
    def __init__(self, window_sec: float) -> None:
        self._window_sec = window_sec
        self._items: Deque[Tuple[float, float, float]] = deque()

    def push(self, ts: float, price: float, size: float) -> None:
        self._items.append((ts, price, size))
        self.prune(ts)

    def prune(self, now: float) -> None:
        cutoff = now - self._window_sec
        while self._items and self._items[0][0] < cutoff:
            self._items.popleft()

    def snapshot(self, now: float) -> TradeStats:
        self.prune(now)
        if not self._items:
            return TradeStats(
                count=0,
                volume=0.0,
                vwap=None,
                last_price=None,
                last_size=None,
                first_price=None,
            )

        count = len(self._items)
        volume = 0.0
        notional = 0.0
        for _, price, size in self._items:
            volume += size
            notional += price * size

        vwap = notional / volume if volume > 0 else None
        first_price = self._items[0][1]
        last_price = self._items[-1][1]
        last_size = self._items[-1][2]

        return TradeStats(
            count=count,
            volume=volume,
            vwap=vwap,
            last_price=last_price,
            last_size=last_size,
            first_price=first_price,
        )

    def items(self) -> Iterable[Tuple[float, float, float]]:
        return list(self._items)
