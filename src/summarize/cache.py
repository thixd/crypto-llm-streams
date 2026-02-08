from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Dict, Optional

from .schema import Summary


@dataclass
class CacheEntry:
    value: Summary
    expires_at: float


class TTLCache:
    def __init__(self, ttl_sec: float) -> None:
        # Cache entries for a fixed TTL in seconds.
        self._ttl_sec = ttl_sec
        self._items: Dict[str, CacheEntry] = {}

    def get(self, key: str) -> Optional[Summary]:
        # Return cached value if present and not expired.
        entry = self._items.get(key)
        if entry is None:
            return None
        if entry.expires_at <= time.time():
            self._items.pop(key, None)
            return None
        return entry.value

    def set(self, key: str, value: Summary) -> None:
        # Store value with expiry based on configured TTL.
        self._items[key] = CacheEntry(value=value, expires_at=time.time() + self._ttl_sec)
