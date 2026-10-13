"""T1.6 AC: đọc lại identical · time travel đọc được phiên cũ · partition theo ``date``."""

from __future__ import annotations

import json
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest

from smplatform.ingest.bronze import (
    bronze_sort_key,
    parse_records,
    read_bronze,
    write_bronze,
)

FIXTURES = Path(__file__).parent / "fixtures" / "transfer_v1" / "valid"


@pytest.fixture()
def records() -> list[dict[str, Any]]:
    return parse_records(
        path.read_text(encoding="utf-8") for path in sorted(FIXTURES.glob("*.json"))
    )


def _variant_raw(base_file: str, *, tx_hash: str, log_index: int, day_offset: int) -> str:
    row = json.loads((FIXTURES / base_file).read_text(encoding="utf-8"))
    row["tx_hash"] = tx_hash
    row["log_index"] = log_index
    row["block_time"] = row["block_time"] + day_offset * 86400
    return json.dumps(row)


def _assert_same_rows(got: list[dict[str, Any]], want: list[dict[str, Any]]) -> None:
    assert len(got) == len(want)
    for left, right in zip(
        sorted(got, key=bronze_sort_key), sorted(want, key=bronze_sort_key), strict=True
    ):
        assert left.keys() == right.keys()
        for key in right:
            if key == "amount":
                assert Decimal(str(left[key])) == Decimal(str(right[key])), key
            else:
                assert left[key] == right[key], key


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
    more = parse_records(
        [
            _variant_raw(
                "usdt_cex_dump.json", tx_hash="0x" + "aa" * 32, log_index=11, day_offset=0
            ),
            _variant_raw(
                "usdt_cex_dump.json", tx_hash="0x" + "bb" * 32, log_index=12, day_offset=40
            ),
        ]
    )
    write_bronze(more, uri)

    assert len(read_bronze(uri)) == len(records) + 2
    _assert_same_rows(read_bronze(uri, version=0), records)


def test_partition_by_date(tmp_path: Path, records: list[dict[str, Any]]) -> None:
    uri = str(tmp_path / "bronze")
    write_bronze(records, uri)
    write_bronze(
        parse_records(
            [
                _variant_raw(
                    "wbtc_transfer.json", tx_hash="0x" + "cc" * 32, log_index=21, day_offset=7
                )
            ]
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


def test_cli_loads_fixture_dir(
    tmp_path: Path,
    records: list[dict[str, Any]],
    capsys: pytest.CaptureFixture[str],
) -> None:
    from smplatform.ingest.bronze_cli import main

    uri = str(tmp_path / "bronze")
    exit_code = main(["--input", str(FIXTURES), "--uri", uri])
    assert exit_code == 0
    _assert_same_rows(read_bronze(uri), records)
    assert f"+{len(records)} rows" in capsys.readouterr().out
