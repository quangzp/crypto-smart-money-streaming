"""T1.6 AC (bronze v2, T3.0g): đọc lại identical · time travel · partition theo ``date``."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from smplatform.ingest.bronze import (
    bronze_rows_from_page,
    bronze_sort_key,
    read_bronze,
    write_bronze,
)

FIXTURES = Path(__file__).parent / "fixtures" / "transfer_raw" / "valid"
DAY = 86400


def _raws(*names: str) -> list[dict]:
    return [json.loads((FIXTURES / n).read_text(encoding="utf-8")) for n in names]


def _rows(raws: list[dict], page: int = 0) -> list[dict[str, Any]]:
    return bronze_rows_from_page(json.dumps({"transfers": raws}), 100, 199, page)


def _variant(name: str, *, tx_hash: str, log_index: int, day_offset: int) -> dict:
    row = _raws(name)[0]
    row.update(
        tx_hash=tx_hash, log_index=log_index, block_time=row["block_time"] + day_offset * DAY
    )
    return row


@pytest.fixture()
def records() -> list[dict[str, Any]]:
    return _rows(_raws(*sorted(p.name for p in FIXTURES.glob("*.json"))))


def _assert_same_rows(got: list[dict[str, Any]], want: list[dict[str, Any]]) -> None:
    assert len(got) == len(want)
    for left, right in zip(
        sorted(got, key=bronze_sort_key), sorted(want, key=bronze_sort_key), strict=True
    ):
        assert left == right


def test_read_back_identical(tmp_path: Path, records: list[dict[str, Any]]) -> None:
    uri = str(tmp_path / "bronze")
    assert write_bronze(records, uri) == len(records)
    _assert_same_rows(read_bronze(uri), records)


def test_append_keeps_duplicates(tmp_path: Path, records: list[dict[str, Any]]) -> None:
    uri = str(tmp_path / "bronze")
    write_bronze(records, uri)
    write_bronze(records, uri)
    assert len(read_bronze(uri)) == 2 * len(records)


def test_time_travel_reads_previous_version(tmp_path: Path, records: list[dict[str, Any]]) -> None:
    uri = str(tmp_path / "bronze")
    write_bronze(records, uri)
    more = _rows(
        [
            _variant("usdt_cex_dump.json", tx_hash="0x" + "aa" * 32, log_index=11, day_offset=0),
            _variant("usdt_cex_dump.json", tx_hash="0x" + "bb" * 32, log_index=12, day_offset=40),
        ],
        page=1,
    )
    write_bronze(more, uri)

    assert len(read_bronze(uri)) == len(records) + 2
    _assert_same_rows(read_bronze(uri, version=0), records)


def test_partition_by_date(tmp_path: Path, records: list[dict[str, Any]]) -> None:
    uri = str(tmp_path / "bronze")
    write_bronze(records, uri)
    write_bronze(
        _rows(
            [_variant("wbtc_transfer.json", tx_hash="0x" + "cc" * 32, log_index=21, day_offset=7)],
            page=1,
        ),
        uri,
    )

    all_rows = read_bronze(uri)
    dates = {row["date"] for row in all_rows}
    assert len(dates) >= 2
    for date in dates:
        rows = read_bronze(uri, date=date)
        assert rows
        assert all(row["date"] == date for row in rows)
        assert len(rows) == sum(1 for row in all_rows if row["date"] == date)
    assert any(path.name.startswith("date=") for path in Path(uri).iterdir())


def test_bad_record_without_block_time_goes_to_unknown_partition(tmp_path: Path) -> None:
    uri = str(tmp_path / "bronze")
    broken = {k: v for k, v in _raws("eth_native_transfer.json")[0].items() if k != "block_time"}
    write_bronze(_rows([broken]), uri)
    (row,) = read_bronze(uri, date="unknown")
    assert json.loads(row["payload"]) == broken and row["block_time"] is None
