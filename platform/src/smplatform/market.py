"""Dữ liệu thị trường (nguồn thứ 2, khác on-chain): Binance public API + CoinGecko — không cần API
key.

- Giá theo giờ (klines) → ``PriceBook`` để quy đổi ``value_usd`` cho transfer (join giá, Bài 2)
- Futures: funding rate, open interest, taker buy/sell ratio — các chỉ số "Futures Markets" kiểu
  CryptoQuant
- CoinGecko: market cap, volume 24h, circulating supply cho phần header trang Summary

Mỗi client bọc retry (tenacity, backoff mũ) + circuit breaker riêng cho từng host.
"""

from __future__ import annotations

import bisect
import time
from dataclasses import dataclass, field

import httpx
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

from smplatform.resilience import CircuitBreaker

SPOT = "https://api.binance.com"
FUTURES = "https://fapi.binance.com"
COINGECKO = "https://api.coingecko.com/api/v3"
HOUR_MS = 3_600_000

# token on-chain → cặp giao dịch dùng làm giá (stablecoin cố định 1 USD)
PRICE_SYMBOL = {"ETH": "ETHUSDT", "WBTC": "BTCUSDT"}
STABLE = {"USDT", "USDC"}

_retry = retry(
    retry=retry_if_exception_type(httpx.HTTPError),
    wait=wait_exponential(multiplier=0.5, min=0.5, max=10),
    stop=stop_after_attempt(4),
    reraise=True,
)


@dataclass(frozen=True)
class MarketPoint:
    """Một điểm dữ liệu thị trường — cũng là payload của Kafka topic ``market.v1``."""

    # price | volume | funding_rate | open_interest | open_interest_usd |
    # taker_buy_sell_ratio
    metric: str
    ts: int  # unix giây, đầu kỳ
    value: float
    symbol: str = "ETHUSDT"
    source: str = "binance"
    interval: str = "1h"

    def to_record(self) -> dict:
        return {"schema_version": "v1", **self.__dict__}


class BinanceClient:
    def __init__(self, client: httpx.Client | None = None) -> None:
        self._http = client or httpx.Client(timeout=15.0)
        self.breaker = CircuitBreaker("binance")

    @_retry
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
            points.append(MarketPoint("volume", ts, float(k[7]), symbol))  # quote volume (USDT)
        return points

    def funding_points(
        self, start_s: int, end_s: int, symbol: str = "ETHUSDT"
    ) -> list[MarketPoint]:
        rows = self._get(
            f"{FUTURES}/fapi/v1/fundingRate",
            {"symbol": symbol, "startTime": start_s * 1000, "endTime": end_s * 1000, "limit": 1000},
        )
        return [
            # lưu dạng % (0.0001 → 0.01) để hiển thị trực tiếp như CryptoQuant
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
        # Binance chỉ giữ ~30 ngày lịch sử OI → backfill sâu hơn là không thể (ghi rõ
        # trong tài liệu)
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


class CoinGeckoClient:
    """Header trang Summary (market cap, volume 24h, supply). Free tier ~30 req/phút → cache 60
    giây.
    """

    def __init__(self, client: httpx.Client | None = None, ttl: float = 60.0) -> None:
        self._http = client or httpx.Client(timeout=15.0)
        self.breaker = CircuitBreaker("coingecko", failure_threshold=3, reset_after=120)
        self._ttl = ttl
        self._cache: tuple[float, dict] | None = None

    @_retry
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


@dataclass
class PriceBook:
    """Giá đóng cửa theo giờ cho từng token → ``price_at(token, ts)`` (giờ gần nhất ≤ ts)."""

    series: dict[str, tuple[list[int], list[float]]] = field(default_factory=dict)

    def add(self, token: str, points: list[tuple[int, float]]) -> None:
        points = sorted(points)
        self.series[token] = ([p[0] for p in points], [p[1] for p in points])

    def price_at(self, token: str, ts: int) -> float | None:
        if token in STABLE:
            return 1.0
        if token not in self.series:
            return None
        times, values = self.series[token]
        i = bisect.bisect_right(times, ts) - 1
        if i < 0:
            return values[0] if values else None  # trước dữ liệu giá: dùng giá sớm nhất
        return values[i]

    @classmethod
    def from_binance(cls, client: BinanceClient, start_s: int, end_s: int) -> PriceBook:
        book = cls()
        for token, symbol in PRICE_SYMBOL.items():
            klines = client.klines(symbol, start_s * 1000 - HOUR_MS, end_s * 1000 + HOUR_MS)
            book.add(token, [(int(k[0]) // 1000, float(k[4])) for k in klines])
        return book
