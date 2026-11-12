from __future__ import annotations

import httpx

from smplatform.core.pricing import PRICE_SYMBOL, MarketPoint, PriceBook
from smplatform.infra.resilience import CircuitBreaker, http_retry

SPOT = "https://api.binance.com"


FUTURES = "https://fapi.binance.com"


HOUR_MS = 3_600_000


class BinanceClient:
    def __init__(self, client: httpx.Client | None = None) -> None:
        self._http = client or httpx.Client(timeout=15.0)
        self.breaker = CircuitBreaker("binance")

    @http_retry
    def _get(self, url: str, params: dict) -> list | dict:
        def call() -> list | dict:
            resp = self._http.get(url, params=params)
            resp.raise_for_status()
            return resp.json()

        return self.breaker.call(call)

    def klines(self, symbol: str, start_ms: int, end_ms: int, interval: str = "1h") -> list[list]:
        rows: list[list] = []
        cursor = start_ms
        while cursor < end_ms:
            page = self._get(
                f"{SPOT}/api/v3/klines",
                {
                    "symbol": symbol,
                    "interval": interval,
                    "startTime": cursor,
                    "endTime": end_ms,
                    "limit": 1000,
                },
            )
            if not page:
                break
            rows.extend(page)
            cursor = int(page[-1][0]) + 1
            if len(page) < 1000:
                break
        return rows

    def price_points(self, start_s: int, end_s: int, symbol: str = "ETHUSDT") -> list[MarketPoint]:
        points: list[MarketPoint] = []
        for k in self.klines(symbol, start_s * 1000, end_s * 1000):
            ts = int(k[0]) // 1000
            points.append(MarketPoint("price", ts, float(k[4]), symbol))
            points.append(MarketPoint("volume", ts, float(k[7]), symbol))
        return points

    def funding_points(
        self, start_s: int, end_s: int, symbol: str = "ETHUSDT"
    ) -> list[MarketPoint]:
        rows = self._get(
            f"{FUTURES}/fapi/v1/fundingRate",
            {"symbol": symbol, "startTime": start_s * 1000, "endTime": end_s * 1000, "limit": 1000},
        )
        return [
            MarketPoint(
                "funding_rate",
                int(r["fundingTime"]) // 1000,
                float(r["fundingRate"]) * 100,
                symbol,
                interval="8h",
            )
            for r in rows
        ]

    def open_interest_points(self, symbol: str = "ETHUSDT", limit: int = 500) -> list[MarketPoint]:
        rows = self._get(
            f"{FUTURES}/futures/data/openInterestHist",
            {"symbol": symbol, "period": "1h", "limit": limit},
        )
        points: list[MarketPoint] = []
        for r in rows:
            ts = int(r["timestamp"]) // 1000
            points.append(MarketPoint("open_interest", ts, float(r["sumOpenInterest"]), symbol))
            points.append(
                MarketPoint("open_interest_usd", ts, float(r["sumOpenInterestValue"]), symbol)
            )
        return points

    def taker_ratio_points(self, symbol: str = "ETHUSDT", limit: int = 500) -> list[MarketPoint]:
        rows = self._get(
            f"{FUTURES}/futures/data/takerlongshortRatio",
            {"symbol": symbol, "period": "1h", "limit": limit},
        )
        return [
            MarketPoint(
                "taker_buy_sell_ratio",
                int(r["timestamp"]) // 1000,
                float(r["buySellRatio"]),
                symbol,
            )
            for r in rows
        ]


def price_book_from_binance(client: BinanceClient, start_s: int, end_s: int) -> PriceBook:
    book = PriceBook()
    for token, symbol in PRICE_SYMBOL.items():
        klines = client.klines(symbol, start_s * 1000 - HOUR_MS, end_s * 1000 + HOUR_MS)
        book.add(token, [(int(k[0]) // 1000, float(k[4])) for k in klines])
    return book
