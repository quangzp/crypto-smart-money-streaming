from __future__ import annotations

import json
import time
from collections.abc import Callable
from typing import Any

# Redis lỗi thì bỏ qua một lúc, để từng yêu cầu không phải chờ hết timeout khi đang đổi master
REDIS_RETRY_AFTER_S = 5.0


class Cache:
    def __init__(self, use_redis: bool = False, ttl: int = 30) -> None:
        self.ttl = ttl
        self._local: dict[str, tuple[float, str]] = {}
        self._redis = None
        self._redis_down_until = 0.0
        if use_redis:
            from smplatform.infra.redis import connect

            self._redis = connect(fail_fast=True)
        self.hits = self.misses = 0

    def get_or_set(self, key: str, fn: Callable[[], object], ttl: int | None = None) -> object:
        ttl = ttl or self.ttl
        raw = self._try_redis(lambda r: r.get(key))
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
        self._try_redis(lambda r: r.setex(key, ttl, raw))
        return value

    def _try_redis(self, op: Callable[[Any], Any]) -> Any:
        if self._redis is None or time.monotonic() < self._redis_down_until:
            return None
        try:
            return op(self._redis)
        except Exception:
            self._redis_down_until = time.monotonic() + REDIS_RETRY_AFTER_S
            return None
