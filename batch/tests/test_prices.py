"""Giá daily Binance klines — test qua httpx.MockTransport (không cần mạng)."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal

import httpx
import pytest
from tenacity import wait_none

from smplatform.ingest import prices
from smplatform.ingest.prices import MIRROR_API, PriceTable, fetch_daily_prices, load_cache

DAY_MS = 86_400_000
# "bây giờ" = 2026-10-15 12:00 UTC → nến 2026-10-15 chưa đóng
NOW_MS = int(datetime(2026, 10, 15, 12, tzinfo=UTC).timestamp() * 1000)
BASE = {"ETHUSDT": 2500.0, "USDCUSDT": 0.9999, "BTCUSDT": 60000.0}


def _klines(pair: str, start_ms: int, limit: int) -> list[list]:
    """Nến 1d giống Binance: open 00:00 UTC, close = open + 1 ngày − 1ms; close
    tăng 1/ngày để phân biệt; có cả nến hôm nay (chưa đóng)."""
    first_open = -(-start_ms // DAY_MS) * DAY_MS  # nến đầu mở từ startTime trở đi
    rows = []
    open_ms = first_open
    while open_ms <= NOW_MS and len(rows) < limit:
        day = (open_ms - first_open) // DAY_MS
        close = str(BASE[pair] + day)
        rows.append(
            [open_ms, "0", "0", "0", close, "0", open_ms + DAY_MS - 1, "0", 0, "0", "0", "0"]
        )
        open_ms += DAY_MS
    return rows


class FakeBinance:
    def __init__(self, status: dict[str, list[int]] | None = None) -> None:
        # status[host] = hàng đợi mã lỗi trả trước khi trả dữ liệu thật
        self.status = status or {}
        self.calls: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.calls.append(request)
        queue = self.status.get(request.url.host, [])
        if queue:
            return httpx.Response(queue.pop(0), json={"code": -1, "msg": "fake"})
        assert request.url.path == "/api/v3/klines"
        params = request.url.params
        assert params["interval"] == "1d"
        return httpx.Response(
            200, json=_klines(params["symbol"], int(params["startTime"]), int(params["limit"]))
        )

    def symbols(self) -> list[str]:
        return [c.url.params["symbol"] for c in self.calls if "symbol" in c.url.params]


@pytest.fixture(autouse=True)
def _no_backoff(monkeypatch):
    monkeypatch.setattr(prices._get_klines.retry, "wait", wait_none())


def _fetch(fake: FakeBinance, tmp_path, days: int = 10, **kw) -> PriceTable:
    client = httpx.Client(transport=httpx.MockTransport(fake))
    return fetch_daily_prices(
        days=days, cache_path=tmp_path / "cache.json", client=client, now_ms=NOW_MS, **kw
    )


def _ts(date: str) -> int:
    return int(datetime.fromisoformat(date).replace(tzinfo=UTC).timestamp()) + 3600


def test_fetch_maps_pairs_and_uses_close(tmp_path):
    fake = FakeBinance()
    table = _fetch(fake, tmp_path)

    # USDT là quote → không fetch; WBTC dùng cặp BTCUSDT
    assert sorted(fake.symbols()) == ["BTCUSDT", "ETHUSDT", "USDCUSDT"]
    cache = load_cache(tmp_path / "cache.json")
    assert set(cache) == {"ETH", "USDC", "WBTC"}
    # 10 ngày đã đóng: 2026-10-05 .. 2026-10-14; nến hôm nay (chưa đóng) bị bỏ
    assert sorted(cache["ETH"]) == [f"2026-10-{d:02d}" for d in range(5, 15)]
    assert cache["ETH"]["2026-10-05"] == 2500.0
    assert cache["WBTC"]["2026-10-14"] == 60009.0
    # ngày hiện tại forward-fill từ hôm qua; USDT luôn $1
    assert table.price("ETH", _ts("2026-10-15")) == 2509.0
    assert table.price("USDT", _ts("2026-10-10")) == 1.0
    assert table.value("ETH", _ts("2026-10-06"), Decimal("2")) == 5002.0


def test_paginates_beyond_klines_limit(tmp_path):
    fake = FakeBinance()
    _fetch(fake, tmp_path, days=1500)

    assert fake.symbols().count("ETHUSDT") == 2  # 1000 + 500 nến
    assert len(load_cache(tmp_path / "cache.json")["ETH"]) == 1500


def test_cache_sufficient_skips_fetch(tmp_path):
    _fetch(FakeBinance(), tmp_path)
    fake = FakeBinance()
    _fetch(fake, tmp_path)
    assert fake.calls == []


def test_451_switches_to_mirror(tmp_path):
    fake = FakeBinance(status={"api.binance.com": [451]})
    _fetch(fake, tmp_path, api_base="https://api.binance.com")

    hosts = [c.url.host for c in fake.calls]
    assert hosts[0] == "api.binance.com"
    # sau 451: mọi request còn lại (kể cả các cặp sau) đi qua mirror
    assert set(hosts[1:]) == {httpx.URL(MIRROR_API).host}
    assert set(load_cache(tmp_path / "cache.json")) == {"ETH", "USDC", "WBTC"}


def test_429_retried_then_succeeds(tmp_path):
    fake = FakeBinance(status={"api.binance.com": [429, 429]})
    _fetch(fake, tmp_path, api_base="https://api.binance.com")

    assert fake.symbols()[:3] == ["ETHUSDT"] * 3
    assert "ETH" in load_cache(tmp_path / "cache.json")


def test_418_not_retried_and_keeps_old_cache(tmp_path):
    (tmp_path / "cache.json").write_text('{"ETH": {"2026-10-01": 2400.0}}', encoding="utf-8")
    fake = FakeBinance(status={"api.binance.com": [418] * 3})
    table = _fetch(fake, tmp_path, api_base="https://api.binance.com")

    # mỗi cặp đúng 1 call (không retry khi IP bị ban), ingestion không crash
    assert len(fake.calls) == 3
    assert table.price("ETH", _ts("2026-10-10")) == 2400.0
    assert table.price("WBTC", _ts("2026-10-10")) == 0.0
    assert table.price("USDC", _ts("2026-10-10")) == 1.0
