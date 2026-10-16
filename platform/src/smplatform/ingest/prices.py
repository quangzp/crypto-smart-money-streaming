"""Join giá daily Binance → ``price_usd``/``value_usd`` (T2.1, boundary §4).

Giá daily UTC theo (token, ngày của ``block_time``) = **close** nến 1d của Binance
Spot ``GET /api/v3/klines`` (public, không cần API key; nến 1d mở 00:00 UTC). Quote
USDT coi ≈ USD. Cache JSON để ingest restart không refetch (rate limit theo IP:
429 lặp lại → 418 ban IP). Stablecoin USDT/USDC fallback $1.0; ETH/WBTC forward-fill
từ ngày gần nhất có giá.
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
    retry_if_exception,
    stop_after_attempt,
    wait_exponential,
)

_logger = logging.getLogger(__name__)

# USDT không fetch: là đồng quote → luôn $1 (fallback stablecoin của PriceTable).
# WBTC neo 1:1 BTC → dùng cặp BTCUSDT (thanh khoản sâu, lịch sử đủ).
BINANCE_SYMBOLS = {
    "ETH": "ETHUSDT",
    "USDC": "USDCUSDT",
    "WBTC": "BTCUSDT",
}
STABLECOINS = ("USDT", "USDC")
DEFAULT_API = os.environ.get("BINANCE_API_BASE", "https://api.binance.com")
# Mirror market data công khai — dùng khi api.binance.com chặn theo vùng (HTTP 451).
MIRROR_API = "https://data-api.binance.vision"
DEFAULT_CACHE = os.environ.get("PRICE_CACHE_PATH", "data/price_cache.json")
KLINES_LIMIT = 1000  # trần nến/request của /api/v3/klines
_DAY_MS = 86_400_000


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

    def dates(self) -> list[str]:
        """Mọi ngày (ISO) có giá ở ít nhất một token, tăng dần."""
        return sorted({d for series in self._prices.values() for d in series})


def load_cache(path: str | Path = DEFAULT_CACHE) -> dict[str, dict[str, float]]:
    file = Path(path)
    if not file.exists():
        return {}
    return json.loads(file.read_text(encoding="utf-8"))


def save_cache(prices: dict[str, dict[str, float]], path: str | Path = DEFAULT_CACHE) -> None:
    file = Path(path)
    file.parent.mkdir(parents=True, exist_ok=True)
    file.write_text(json.dumps(prices, indent=0, sort_keys=True), encoding="utf-8")


def _retryable(exc: BaseException) -> bool:
    """Retry lỗi transport, 429 (rate limit) và 5xx. KHÔNG retry 418 (IP đã bị ban —
    gọi tiếp chỉ kéo dài ban) hay 4xx khác (451 vùng bị chặn, symbol sai…)."""
    if isinstance(exc, httpx.HTTPStatusError):
        status = exc.response.status_code
        return status == 429 or status >= 500
    return isinstance(exc, httpx.TransportError)


@retry(
    retry=retry_if_exception(_retryable),
    wait=wait_exponential(multiplier=2, min=4, max=60),
    stop=stop_after_attempt(4),
    before_sleep=before_sleep_log(_logger, logging.WARNING),
    reraise=True,
)
def _get_klines(http: httpx.Client, api_base: str, params: dict[str, str]) -> list[list]:
    response = http.get(f"{api_base}/api/v3/klines", params=params)
    response.raise_for_status()
    return response.json()


def _fetch_symbol(
    http: httpx.Client, api_base: str, pair: str, days: int, now_ms: int
) -> dict[str, float]:
    """Nến 1d của ``pair`` trong ``days`` ngày gần nhất → ``{date_iso: close}``.

    Bỏ nến chưa đóng (ngày hiện tại — close chỉ là giá tạm thời) để cache không giữ
    vĩnh viễn giá dở dang; ngày đó được forward-fill từ ngày trước.
    """
    series: dict[str, float] = {}
    # neo theo 00:00 UTC → đúng ``days`` nến đã đóng (khớp điều kiện cache đủ)
    start_ms = (now_ms // _DAY_MS - days) * _DAY_MS
    while start_ms < now_ms:
        rows = _get_klines(
            http,
            api_base,
            {
                "symbol": pair,
                "interval": "1d",
                "startTime": str(start_ms),
                "limit": str(KLINES_LIMIT),
            },
        )
        for row in rows:
            open_ms, close, close_ms = int(row[0]), row[4], int(row[6])
            if close_ms >= now_ms:
                continue
            date = datetime.fromtimestamp(open_ms / 1000, tz=UTC).date().isoformat()
            series[date] = float(close)
        if len(rows) < KLINES_LIMIT:
            break
        start_ms = int(rows[-1][0]) + _DAY_MS
    return series


def fetch_daily_prices(
    days: int,
    cache_path: str | Path = DEFAULT_CACHE,
    api_base: str = DEFAULT_API,
    timeout: float = 30.0,
    client: httpx.Client | None = None,
    now_ms: int | None = None,
) -> PriceTable:
    """Fetch giá daily cho whitelist, merge vào cache, trả về PriceTable.

    ``days``: số ngày lịch sử cần (≥56 cho AC 8 tuần + margin). Coin nào fetch
    fail (kể cả 429/418) → giữ giá cache cũ, KHÔNG crash ingestion —
    value_usd có thể 0/recompute lại từ amount_raw khi có giá (bronze immutable).
    ``api_base`` trả 451 (chặn theo vùng) → tự chuyển sang ``MIRROR_API`` cho cả lượt.
    """
    cache = load_cache(cache_path)
    http = client or httpx.Client(timeout=timeout)
    now_ms = now_ms if now_ms is not None else int(time.time() * 1000)
    for symbol, pair in BINANCE_SYMBOLS.items():
        have = cache.get(symbol, {})
        if len(have) >= days:
            continue
        try:
            try:
                series = _fetch_symbol(http, api_base, pair, days, now_ms)
            except httpx.HTTPStatusError as exc:
                if exc.response.status_code != 451 or api_base == MIRROR_API:
                    raise
                _logger.warning(
                    "%s trả 451 (chặn theo vùng) — chuyển sang %s", api_base, MIRROR_API
                )
                api_base = MIRROR_API
                series = _fetch_symbol(http, api_base, pair, days, now_ms)
        except httpx.HTTPError as exc:
            _logger.warning(
                "giá %s fetch fail (%s) — dùng cache cũ (%d ngày)", symbol, exc, len(have)
            )
            continue
        # giữ giá cũ nếu fetch mới không phủ
        cache[symbol] = {**series, **have}
    save_cache(cache, cache_path)
    return PriceTable(cache)
