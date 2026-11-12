"""Loader raw → bronze v2 (2026-10-16): bronze suy ra từ raw zone, giữ cả bản ghi hỏng."""

from __future__ import annotations

import json

from smplatform.ingest.bronze import UNKNOWN_DATE, bronze_rows_from_page, read_bronze
from smplatform.ingest.bronze_loader import BronzeLoader
from smplatform.ingest.ranges import PostgresRangeStore
from smplatform.ingest.rawzone import RawZone

GOOD = {
    "tx_hash": "0x" + "a" * 64,
    "log_index": 3,
    "block_number": 1001,
    "block_time": 1_791_000_000,
    "from_address": "0x" + "11" * 20,
    "to_address": None,
    "token_symbol": "ETH",
    "token_address": None,
    "amount_raw": "1",
    "decimals": 18,
}


def _page(transfers: list) -> str:
    return json.dumps({"schema_version": "v3", "transfers": transfers, "next_cursor": None})


def test_page_rows_keep_every_element_including_broken_ones() -> None:
    broken = {**GOOD, "tx_hash": 123, "block_time": "yesterday"}
    rows = bronze_rows_from_page(_page([GOOD, broken, "not-an-object"]), 1000, 1009, 2)
    assert [r["record_index"] for r in rows] == [0, 1, 2]
    assert json.loads(rows[0]["payload"]) == GOOD, "payload = JSON gốc của phần tử"
    assert (rows[0]["tx_hash"], rows[0]["block_time"], rows[0]["date"]) == (
        GOOD["tx_hash"],
        GOOD["block_time"],
        "2026-10-03",
    )
    assert (rows[1]["tx_hash"], rows[1]["block_time"], rows[1]["date"]) == (
        None,
        None,
        UNKNOWN_DATE,
    )
    assert rows[2]["payload"] == '"not-an-object"'
    assert {(r["source_from_block"], r["source_to_block"], r["source_page"]) for r in rows} == {
        (1000, 1009, 2)
    }


def test_unparseable_page_becomes_one_row_with_raw_text() -> None:
    rows = bronze_rows_from_page('{"transfers": [ broken', 1000, 1009, 0)
    assert len(rows) == 1
    assert rows[0]["record_index"] == -1 and rows[0]["payload"] == '{"transfers": [ broken'


def _ingest_range(pg, raw: RawZone, from_block: int, to_block: int, pages: list[list]) -> None:
    store = PostgresRangeStore(pg, "s", start_block=1000, range_blocks=10)
    claimed = store.claim(to_block, "test")
    assert (claimed.from_block, claimed.to_block) == (from_block, to_block)
    for n, transfers in enumerate(pages):
        raw.save_page(json.loads(_page(transfers)), from_block, to_block, n)
    store.complete(claimed, rows=sum(map(len, pages)), pages=len(pages))


def test_loader_loads_done_ranges_once_and_is_at_least_once(pg, tmp_path) -> None:
    raw = RawZone(tmp_path / "raw")
    bronze = str(tmp_path / "bronze")
    second = {**GOOD, "tx_hash": "0x" + "b" * 64, "block_number": 1005}
    _ingest_range(pg, raw, 1000, 1009, [[GOOD], [second, {**GOOD, "amount_raw": "-5"}]])
    loader = BronzeLoader(pg, "s", raw, bronze)

    assert loader.pending() == [(1000, 1009)]
    stats = loader.run_once()
    assert (stats.ranges, stats.pages, stats.rows) == (1, 2, 3), "bản hỏng (-5) vẫn vào bronze"
    assert loader.pending() == [], "dải đã nạp không bị nạp lại"
    assert loader.run_once().rows == 0

    # chết sau khi ghi bronze, trước khi đánh dấu ⇒ nạp lại ⇒ bronze trùng (silver dedup)
    with pg.cursor() as cur:
        cur.execute("DELETE FROM bronze_loads WHERE stream = 's'")
    pg.commit()
    assert loader.run_once().rows == 3
    rows = read_bronze(bronze)
    assert len(rows) == 6 and len({(r["source_page"], r["record_index"]) for r in rows}) == 3


def test_loader_ignores_ranges_not_done_yet(pg, tmp_path) -> None:
    raw = RawZone(tmp_path / "raw")
    store = PostgresRangeStore(pg, "s", start_block=1000, range_blocks=10)
    store.claim(1009, "worker")  # đang leased — chưa xong
    loader = BronzeLoader(pg, "s", raw, str(tmp_path / "bronze"))
    assert loader.pending() == []
