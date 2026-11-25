from __future__ import annotations

import time
from collections.abc import Callable
from typing import TypeVar

import httpx
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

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
        is_failure: Callable[[Exception], bool] = lambda _exc: True,
    ) -> None:
        self.name = name
        # lỗi nào nói lên sức khoẻ dịch vụ: 4xx do chính yêu cầu sai (vd. ví không có trong
        # seed của nguồn) không được làm mở mạch — nếu không, một ví hỏng chặn cả shard (D4)
        self.is_failure = is_failure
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
        except Exception as exc:
            if self.is_failure(exc):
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


def is_client_error(exc: BaseException) -> bool:
    """4xx do chính yêu cầu (trừ 429 quá tải): thử lại không giúp gì, dịch vụ vẫn khoẻ."""
    if not isinstance(exc, httpx.HTTPStatusError):
        return False
    status = exc.response.status_code
    return 400 <= status < 500 and status != 429


def is_service_failure(exc: BaseException) -> bool:
    """Lỗi tính cho circuit breaker và đáng thử lại: mạng, 5xx, 429."""
    return isinstance(exc, httpx.HTTPError) and not is_client_error(exc)


http_retry = retry(
    retry=retry_if_exception_type(httpx.HTTPError),
    wait=wait_exponential(multiplier=0.5, min=0.5, max=10),
    stop=stop_after_attempt(4),
    reraise=True,
)
