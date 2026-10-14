from __future__ import annotations

import time

import httpx

from smplatform.infra.resilience import CircuitBreaker, http_retry

COINGECKO = "https://api.coingecko.com/api/v3"


class CoinGeckoClient:
    def __init__(self, client: httpx.Client | None = None, ttl: float = 60.0) -> None:
        self._http = client or httpx.Client(timeout=15.0)
        self.breaker = CircuitBreaker("coingecko", failure_threshold=3, reset_after=120)
        self._ttl = ttl
        self._cache: tuple[float, dict] | None = None

    @http_retry
    def _fetch(self) -> dict:
        def call() -> dict:
            resp = self._http.get(
                f"{COINGECKO}/coins/ethereum",
                params={
                    "localization": "false",
                    "tickers": "false",
                    "community_data": "false",
                    "developer_data": "false",
                },
            )
            resp.raise_for_status()
            md = resp.json()["market_data"]
            return {
                "price_usd": md["current_price"]["usd"],
                "change_24h_pct": md.get("price_change_percentage_24h"),
                "change_7d_pct": md.get("price_change_percentage_7d"),
                "market_cap_usd": md["market_cap"]["usd"],
                "volume_24h_usd": md["total_volume"]["usd"],
                "circulating_supply": md.get("circulating_supply"),
                "source": "coingecko",
            }

        return self.breaker.call(call)

    def overview(self) -> dict:
        now = time.monotonic()
        if self._cache and now - self._cache[0] < self._ttl:
            return self._cache[1]
        data = self._fetch()
        self._cache = (now, data)
        return data
