"""Circuit breaker quanh nguồn ngoài (Data API của simulator, Binance, CoinGecko).

Trạng thái: CLOSED (gọi bình thường) → OPEN sau ``failure_threshold`` lỗi liên tiếp (từ chối gọi
ngay, không dồn tải lên nguồn đang chết) → HALF_OPEN sau ``reset_after`` giây (cho 1 lần thử) →
CLOSED nếu thành công, OPEN lại nếu thất bại. Kết hợp với retry (tenacity) ở lớp client.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from typing import TypeVar

T = TypeVar("T")


class CircuitOpenError(RuntimeError):
    pass


class CircuitBreaker:
    CLOSED, OPEN, HALF_OPEN = "closed", "open", "half_open"

    def __init__(
        self,
        name: str,
        failure_threshold: int = 5,
        reset_after: float = 30.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.name = name
        self.failure_threshold = failure_threshold
        self.reset_after = reset_after
        self._clock = clock
        self._failures = 0
        self._opened_at = 0.0
        self._state = self.CLOSED

    @property
    def state(self) -> str:
        if self._state == self.OPEN and self._clock() - self._opened_at >= self.reset_after:
            self._state = self.HALF_OPEN
        return self._state

    def call(self, fn: Callable[[], T]) -> T:
        if self.state == self.OPEN:
            raise CircuitOpenError(f"circuit '{self.name}' đang mở — bỏ qua lần gọi")
        try:
            result = fn()
        except Exception:
            self._on_failure()
            raise
        self._on_success()
        return result

    def _on_success(self) -> None:
        self._failures = 0
        self._state = self.CLOSED

    def _on_failure(self) -> None:
        self._failures += 1
        if self._state == self.HALF_OPEN or self._failures >= self.failure_threshold:
            self._state = self.OPEN
            self._opened_at = self._clock()
