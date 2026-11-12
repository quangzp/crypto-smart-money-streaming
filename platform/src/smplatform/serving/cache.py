from __future__ import annotations

import json
import time
from collections.abc import Callable


class Cache:
    def __init__(self, use_redis: bool = False, ttl: int = 30) -> None:
        self.ttl = ttl
        self._local: dict[str, tuple[float, str]] = {}
        self._redis = None
        if use_redis:
            from smplatform.infra.redis import connect

            self._redis = connect()
        self.hits = self.misses = 0

    def get_or_set(self, key: str, fn: Callable[[], object], ttl: int | None = None) -> object:
        ttl = ttl or self.ttl
        raw = None
        try:
            raw = self._redis.get(key) if self._redis else None
        except Exception:
            raw = None
        if raw is None:
            entry = self._local.get(key)
            raw = entry[1] if entry and entry[0] > time.monotonic() else None
        if raw is not None:
            self.hits += 1
            return json.loads(raw)
        self.misses += 1
        value = fn()
        raw = json.dumps(value, default=str)
        self._local[key] = (time.monotonic() + ttl, raw)
        try:
            if self._redis:
                self._redis.setex(key, ttl, raw)
        except Exception:
            pass
        return value
