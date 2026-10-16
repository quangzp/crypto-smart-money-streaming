"""Bảng giá ngày ``prices_daily``: mỗi ô = ``PriceTable.price`` (forward-fill, stablecoin 1.0), ghi
nguyên khối và chỉ ghi khi đổi. Không cần Spark/mạng."""

from __future__ import annotations

from deltalake import DeltaTable

from smplatform.batch.prices.job import build_price_rows, write_prices
from smplatform.ingest.prices import PriceTable

SERIES = {
    "ETH": {"2026-10-01": 2500.0, "2026-10-04": 2600.0},  # thiếu 02, 03 ⇒ forward-fill
    "USDC": {"2026-10-01": 0.9998},  # các ngày khác ⇒ 1.0 (stablecoin)
}


def _row(rows, symbol, day):
    return next(r["price_usd"] for r in rows if (r["token_symbol"], r["date"]) == (symbol, day))


def test_rows_cover_every_day_with_price_table_semantics() -> None:
    rows = build_price_rows(PriceTable(SERIES))
    days = sorted({r["date"] for r in rows})
    assert days == ["2026-10-01", "2026-10-02", "2026-10-03", "2026-10-04"]
    assert _row(rows, "ETH", "2026-10-03") == 2500.0, "forward-fill như PriceTable"
    assert _row(rows, "ETH", "2026-10-04") == 2600.0
    assert _row(rows, "USDC", "2026-10-01") == 0.9998
    assert _row(rows, "USDC", "2026-10-02") == 1.0
    assert {_row(rows, "USDT", d) for d in days} == {1.0}
    assert not [r for r in rows if r["token_symbol"] == "WBTC"], "không có giá ⇒ không có dòng"


def test_empty_cache_gives_no_rows() -> None:
    assert build_price_rows(PriceTable({})) == []


def test_write_only_when_content_changes(tmp_path) -> None:
    uri = str(tmp_path / "prices_daily")
    rows = build_price_rows(PriceTable(SERIES))
    assert write_prices(rows, uri) is True
    version = DeltaTable(uri).version()
    assert write_prices(rows, uri) is False
    assert DeltaTable(uri).version() == version, "không đổi ⇒ không có version Delta mới"
    fixed = build_price_rows(PriceTable({**SERIES, "ETH": {**SERIES["ETH"], "2026-10-02": 2550.0}}))
    assert write_prices(fixed, uri) is True
    stored = DeltaTable(uri).to_pyarrow_table().to_pylist()
    assert _row(stored, "ETH", "2026-10-02") == 2550.0
