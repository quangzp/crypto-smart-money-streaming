from __future__ import annotations

import httpx
from tenacity import retry, retry_if_exception, stop_after_attempt, wait_exponential

from smplatform.infra.resilience import CircuitBreaker, is_service_failure


class DataApiClient:
    def __init__(self, base_url: str, client: httpx.Client | None = None) -> None:
        self._base = base_url.rstrip("/")
        self._http = client or httpx.Client(timeout=20.0)
        self.breaker = CircuitBreaker(
            "data-api", failure_threshold=5, reset_after=20, is_failure=is_service_failure
        )

    # thử lại lỗi mạng / 5xx / 429; 4xx khác trả ngay cho poller (bỏ tạm ví đó, D4)
    @retry(
        retry=retry_if_exception(is_service_failure),
        wait=wait_exponential(multiplier=0.5, min=0.5, max=8),
        stop=stop_after_attempt(4),
        reraise=True,
    )
    def _get(self, path: str, params: dict | None = None) -> dict:
        def call() -> dict:
            resp = self._http.get(self._base + path, params=params)
            resp.raise_for_status()
            return resp.json()

        return self.breaker.call(call)

    def head(self) -> int:
        return int(self._get("/v1/head")["head_block"])

    def transfers(self, address: str, from_block: int, to_block: int, limit: int) -> dict:
        return self._get(
            "/v1/transfers",
            {"address": address, "from_block": from_block, "to_block": to_block, "limit": limit},
        )
