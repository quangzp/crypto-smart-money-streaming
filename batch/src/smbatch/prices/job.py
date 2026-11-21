"""Bảng giá ngày ``prices_daily`` (bảng tham chiếu nhóm §1B của ``gold.md``) — silver join để tính
``value_usd`` (quyết định 2026-10-16: giá không còn gắn ở bước ingest).

Nguồn: giá đóng cửa nến 1d của Binance qua ``ingest/prices.py::fetch_daily_prices`` (có cache JSON).
Bảng gồm mọi (token whitelist, ngày) trong khoảng có giá, mỗi ô = ``PriceTable.price`` của ngày đó
— tức đã forward-fill, stablecoin thiếu ngày = 1.0, giống hệt cách gate cũ (đã gỡ) gắn giá lúc
ingest. Token không có giá nào (``price = 0``) không có dòng ⇒ silver đưa bản ghi vào quarantine
``missing_price``.

Ghi đè nguyên khối (delta-rs, không cần JVM) và **chỉ ghi khi nội dung đổi**. Sửa giá ⇒ chạy lại job
này rồi dựng lại silver.

Chạy:
    python -m smbatch.prices.job --prices-uri s3://lakehouse/lake/batch/gold/prices_daily --days 90
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
from datetime import UTC, date, datetime, timedelta

import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

from smbatch.envfile import load_env_file
from smbatch.ingest.bronze import storage_options_from_env
from smbatch.ingest.prices import DEFAULT_CACHE, PriceTable, fetch_daily_prices
from smbatch.lakelock import run_exclusive
from smbatch.rules.quality import TOKEN_WHITELIST

DEFAULT_PRICES_URI = "data/lake/batch/gold/prices_daily"
PRICES_ARROW_SCHEMA = pa.schema(
    [("token_symbol", pa.string()), ("date", pa.string()), ("price_usd", pa.float64())]
)


def build_price_rows(table: PriceTable, symbols: tuple[str, ...] = TOKEN_WHITELIST) -> list[dict]:
    """(token, ngày) cho mọi ngày từ ngày đầu tới ngày cuối có giá; giá = ``PriceTable.price``."""
    known = table.dates()
    if not known:
        return []
    first, last = date.fromisoformat(known[0]), date.fromisoformat(known[-1])
    rows: list[dict] = []
    for offset in range((last - first).days + 1):
        day = first + timedelta(days=offset)
        noon = int(datetime(day.year, day.month, day.day, 12, tzinfo=UTC).timestamp())
        for symbol in symbols:
            price = table.price(symbol, noon)
            if price > 0:
                rows.append({"token_symbol": symbol, "date": day.isoformat(), "price_usd": price})
    return sorted(rows, key=lambda r: (r["token_symbol"], r["date"]))


def write_prices(rows: list[dict], uri: str, storage_options: dict | None = None) -> bool:
    """Ghi đè bảng nếu nội dung khác bản hiện có; trả về True nếu đã ghi."""
    if DeltaTable.is_deltatable(uri, storage_options=storage_options):
        current = DeltaTable(uri, storage_options=storage_options).to_pyarrow_table().to_pylist()
        if sorted(current, key=lambda r: (r["token_symbol"], r["date"])) == rows:
            return False
    write_deltalake(
        uri,
        pa.Table.from_pylist(rows, schema=PRICES_ARROW_SCHEMA),
        mode="overwrite",
        storage_options=storage_options,
    )
    return True


def main(argv: list[str] | None = None) -> int:
    load_env_file()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--prices-uri", default=os.environ.get("PRICES_URI", DEFAULT_PRICES_URI))
    parser.add_argument("--days", type=int, default=90, help="số ngày lịch sử cần lấy")
    parser.add_argument("--cache", default=os.environ.get("PRICE_CACHE_PATH", DEFAULT_CACHE))
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    rows = build_price_rows(fetch_daily_prices(days=args.days, cache_path=args.cache))

    def job() -> int:
        written = write_prices(rows, args.prices_uri, storage_options_from_env())
        dates = sorted({r["date"] for r in rows})
        span = f"{dates[0]}..{dates[-1]}" if dates else "-"
        print(f"[prices-daily] rows={len(rows)} dates={span} written={int(written)}", flush=True)
        return 0

    return run_exclusive([args.prices_uri], job)


if __name__ == "__main__":
    sys.exit(main())
