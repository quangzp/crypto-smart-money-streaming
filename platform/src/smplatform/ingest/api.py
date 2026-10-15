"""Client Data API v1 — nguồn ngoài duy nhất của poller (boundary contract v2.0).

Poller không biết (và không được biết) phía sau là mock server hay nguồn thật:
cùng đường code retry/timeout/circuit-breaker như production.
"""

from __future__ import annotations

import os
import random

import httpx
from tenacity import (
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
)

DEFAULT_BASE_URL = os.environ.get("API_BASE_URL", "http://localhost:8000")


class DataApiError(RuntimeError):
    """Response không đúng contract (schema_version sai, field thiếu...)."""


class CircuitOpenError(RuntimeError):
    """Circuit breaker đang mở — nguồn ngoài lỗi liên tiếp, ngừng gọi tạm thời."""


class CircuitBreaker:
    """Ngưỡng đơn giản: N lỗi liên tiếp → mở; sau cooldown half-open cho 1 thử."""

    def __init__(self, threshold: int = 5, cooldown_sec: float = 30.0) -> None:
        self.threshold = threshold
        self.cooldown_sec = cooldown_sec
        self._consecutive = 0
        self._opened_at: float | None = None

    def allow(self, now: float) -> bool:
        if self._opened_at is None:
            return True
        return now - self._opened_at >= self.cooldown_sec  # half-open sau cooldown

    def on_success(self) -> None:
        self._consecutive = 0
        self._opened_at = None

    def on_failure(self, now: float) -> None:
        self._consecutive += 1
        if self._consecutive >= self.threshold:
            self._opened_at = now

    @property
    def open(self) -> bool:
        return self._opened_at is not None


class DataApiClient:
    """HTTP client Data API v1. ``pace_per_sec=None`` → không throttle (poller
    bị bào bản thân giới hạn; throttle chủ yếu để test/protect dev)."""

    def __init__(
        self,
        base_url: str = DEFAULT_BASE_URL,
        timeout: float = 30.0,
        page_size: int = 500,
        client: httpx.Client | None = None,
        breaker: CircuitBreaker | None = None,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self.page_size = page_size
        self._client = client or httpx.Client(timeout=timeout)
        self.breaker = breaker or CircuitBreaker()

    @retry(
        retry=retry_if_exception_type((httpx.HTTPError, DataApiError)),
        wait=wait_exponential(multiplier=1, min=1, max=30),
        stop=stop_after_attempt(6),
    )
    def _get(self, path: str, params: dict | None = None, schema_version: str = "v1") -> dict:
        import time as _time

        jitter = random.uniform(0, 0.1) if self.breaker.open else 0.0
        if not self.breaker.allow(_time.monotonic() + jitter):
            raise CircuitOpenError("circuit breaker mở — nguồn ngoài đang lỗi liên tiếp")
        try:
            response = self._client.get(f"{self._base_url}{path}", params=params)
            response.raise_for_status()
            payload = response.json()
        except (httpx.HTTPError, ValueError):
            self.breaker.on_failure(_time.monotonic())
            raise
        if not isinstance(payload, dict):
            self.breaker.on_failure(_time.monotonic())
            raise DataApiError(f"payload không phải object: {payload!r}")
        if payload.get("schema_version") != schema_version:
            self.breaker.on_failure(_time.monotonic())
            raise DataApiError(f"schema_version không hỗ trợ: {payload.get('schema_version')!r}")
        self.breaker.on_success()
        return payload

    def head(self) -> dict:
        return self._get("/v1/head")

    def head_block(self) -> int:
        return int(self.head()["head_block"])

    def transfers(self, address: str, from_block: int, to_block: int | None = None) -> dict:
        params: dict = {"address": address, "from_block": from_block}
        if to_block is not None:
            params["to_block"] = to_block
        params["limit"] = self.page_size
        return self._get("/v1/transfers", params)

    # --- Data API v3 (theo khoảng block — boundary-contract §2.1, §2.2) ---

    def head_block_v3(self) -> int:
        return int(self._get("/v3/head", schema_version="v3")["head_block"])

    def transfers_range(
        self,
        from_block: int,
        to_block: int,
        cursor: str | None = None,
        limit: int | None = None,
    ) -> dict:
        """Một trang ``/v3/transfers``; lặp với ``next_cursor`` đến khi null."""
        params: dict = {
            "from_block": from_block,
            "to_block": to_block,
            "limit": limit or self.page_size,
        }
        if cursor:
            params["cursor"] = cursor
        return self._get("/v3/transfers", params, schema_version="v3")
