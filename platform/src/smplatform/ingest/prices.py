"""Join giá daily CoinGecko → ``price_usd``/``value_usd`` (T2.1, boundary §4).

Giá daily UTC theo (token, ngày của ``block_time``). Cache JSON để poller
restart không refetch (free tier CoinGecko giới hạn cứng). Stablecoin USDT/USDC
fallback $1.0; ETH/WBTC forward-fill từ ngày gần nhất có giá.
"""

from __future__ import annotations

import json
import logging
import os
import time
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import httpx
from tenacity import (
    before_sleep_log,
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
)

_logger = logging.getLogger(__name__)

COINGECKO_IDS = {
    "ETH": "ethereum",
    "USDT": "tether",
    "USDC": "usd-coin",
    "WBTC": "wrapped-bitcoin",
}
STABLECOINS = ("USDT", "USDC")
DEFAULT_API = os.environ.get("COINGECKO_API_BASE", "https://api.coingecko.com/api/v3")
DEFAULT_CACHE = os.environ.get("PRICE_CACHE_PATH", "data/price_cache.json")


def _date_of(block_time: int) -> str:
    return datetime.fromtimestamp(block_time, tz=UTC).date().isoformat()


class PriceTable:
    """Giá daily per token: ``{symbol: {date_iso: price}}``. Thread-unsafe, dùng 1 luồng."""

    def __init__(self, prices: dict[str, dict[str, float]] | None = None) -> None:
        self._prices: dict[str, dict[str, float]] = prices or {}

    def price(self, symbol: str, block_time: int) -> float:
        date = _date_of(block_time)
        series = self._prices.get(symbol, {})
        if date in series:
            return series[date]
        if symbol in STABLECOINS:
            return 1.0
        # forward-fill: ngày gần nhất có giá trước block_time; nếu không có thì
        # ngày gần nhất sau đó; bỏ trống hoàn toàn → 0.0 (value_usd = 0, bronze
        # vẫn giữ amount_raw để recompute khi có giá).
        candidates = [d for d in series if d <= date]
        if candidates:
            return series[max(candidates)]
        later = [d for d in series if d > date]
        if later:
            return series[min(later)]
        return 0.0

    def value(self, symbol: str, block_time: int, amount: Decimal) -> float:
        return float(amount) * self.price(symbol, block_time)


def load_cache(path: str | Path = DEFAULT_CACHE) -> dict[str, dict[str, float]]:
    file = Path(path)
    if not file.exists():
        return {}
    return json.loads(file.read_text(encoding="utf-8"))


def save_cache(prices: dict[str, dict[str, float]], path: str | Path = DEFAULT_CACHE) -> None:
    file = Path(path)
    file.parent.mkdir(parents=True, exist_ok=True)
    file.write_text(json.dumps(prices, indent=0, sort_keys=True), encoding="utf-8")


@retry(
    retry=retry_if_exception_type(httpx.HTTPError),
    wait=wait_exponential(multiplier=2, min=4, max=60),
    stop=stop_after_attempt(4),
    before_sleep=before_sleep_log(_logger, logging.WARNING),
)
def _fetch_coin(http: httpx.Client, api_base: str, coin: str, days: int) -> dict[str, float]:
    response = http.get(
        f"{api_base}/coins/{coin}/market_chart",
        params={"vs_currency": "usd", "days": str(days), "interval": "daily"},
    )
    response.raise_for_status()
    series = {}
    for ts_ms, price in response.json().get("prices", []):
        date = datetime.fromtimestamp(ts_ms / 1000, tz=UTC).date().isoformat()
        series[date] = float(price)
    return series


def fetch_daily_prices(
    days: int,
    cache_path: str | Path = DEFAULT_CACHE,
    api_base: str = DEFAULT_API,
    timeout: float = 30.0,
    client: httpx.Client | None = None,
) -> PriceTable:
    """Fetch giá daily cho whitelist, merge vào cache, trả về PriceTable.

    ``days``: số ngày lịch sử cần (≥56 cho AC 8 tuần + margin). Coin nào fetch
    fail (kể cả 429 free tier) → giữ giá cache cũ, KHÔNG crash ingestion —
    value_usd có thể 0/recompute lại từ amount_raw khi có giá (bronze immutable).
    """
    cache = load_cache(cache_path)
    http = client or httpx.Client(timeout=timeout)
    for symbol, coin in COINGECKO_IDS.items():
        have = cache.get(symbol, {})
        if len(have) >= days:
            continue
        try:
            series = _fetch_coin(http, api_base, coin, days)
        except httpx.HTTPError as exc:
            _logger.warning(
                "giá %s fetch fail (%s) — dùng cache cũ (%d ngày)", symbol, exc, len(have)
            )
            continue
        # giữ giá cũ nếu fetch mới không phủ
        cache[symbol] = {**series, **have}
        time.sleep(1.5)  # free tier ~ vài chục req/phút — pace nhẹ
    save_cache(cache, cache_path)
    return PriceTable(cache)
