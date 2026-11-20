"""GĐ1 chịu lỗi dữ liệu: logic thuần của bộ kiểm bất biến I1–I5 (không cần Spark/Postgres).

Mỗi check được thử với dữ liệu đúng (PASS) và dữ liệu cố ý mất / trùng / hạ cấp (FAIL) — bộ kiểm
chỉ có giá trị nếu nó bắt được đúng loại lỗi mà drill sẽ tiêm vào.
"""

from __future__ import annotations

import json
from decimal import Decimal

import pyarrow as pa

from smbatch.verify.invariants import (
    FAIL,
    PASS,
    PENDING,
    SKIP,
    IngestRange,
    check_bronze_accounted,
    check_converged,
    check_ingest_vs_bronze,
    check_range_coverage,
    check_served_matches_gold,
    check_unique,
    compare_fingerprints,
    fingerprint,
    payload_sha256,
)
from smbatch.verify.sources import bronze_counts_by_range


def _done(a: int, b: int, rows: int = 1) -> IngestRange:
    return IngestRange(a, b, "done", rows)


# --------------------------------------------------------------------------- I1


def test_range_coverage_contiguous_passes() -> None:
    result = check_range_coverage([_done(200, 299), _done(100, 199)], start_block=100)
    assert result.status == PASS
    assert result.detail["covered_through"] == 299


def test_range_coverage_gap_between_done_ranges_fails() -> None:
    result = check_range_coverage([_done(100, 199), _done(300, 399)], start_block=100)
    assert result.status == FAIL
    assert result.detail["gaps"] == [(200, 299)]


def test_range_coverage_gap_before_first_range_fails() -> None:
    assert check_range_coverage([_done(150, 199)], start_block=100).status == FAIL


def test_range_coverage_overlap_fails() -> None:
    result = check_range_coverage([_done(100, 199), _done(150, 249)], start_block=100)
    assert result.status == FAIL
    assert result.detail["overlaps"] == [(150, 199)]


def test_range_coverage_leased_tail_is_pending() -> None:
    ranges = [_done(100, 199), IngestRange(200, 299, "leased", 0)]
    assert check_range_coverage(ranges, start_block=100).status == PENDING


def test_ingest_vs_bronze() -> None:
    ingested = {100: 3, 200: 2}
    assert check_ingest_vs_bronze(ingested, {100: 3, 200: 2}, {100: 3, 200: 2}).status == PASS
    assert check_ingest_vs_bronze(ingested, {100: 3}, {100: 3}).status == PENDING
    lost = check_ingest_vs_bronze(ingested, {100: 3, 200: 2}, {100: 3, 200: 1})
    assert lost.status == FAIL
    assert lost.detail["mismatched"] == [{"from_block": 200, "ingested": 2, "bronze": 1}]
    orphan = check_ingest_vs_bronze({100: 3}, {100: 3}, {100: 3, 900: 5})
    assert orphan.status == FAIL
    assert orphan.detail["bronze_without_ingest"] == [900]


def test_bronze_counts_ignore_reloaded_range() -> None:
    """Loader chết sau khi ghi bronze, trước khi ghi ``bronze_loads`` ⇒ nạp lại ⇒ dòng lặp."""
    rows = [(100, 0, 0), (100, 0, 1), (100, 1, 0), (200, 0, 0)]
    bronze = pa.table(
        {
            "source_from_block": [r[0] for r in rows * 2],
            "source_page": [r[1] for r in rows * 2],
            "record_index": [r[2] for r in rows * 2],
        }
    )
    assert bronze_counts_by_range(bronze) == {100: 3, 200: 1}


def _bronze(rows: list[tuple[str | None, int | None, str]]) -> pa.Table:
    return pa.table(
        {
            "tx_hash": [r[0] for r in rows],
            "log_index": pa.array([r[1] for r in rows], pa.int64()),
            "payload": [r[2] for r in rows],
        }
    )


def test_bronze_accounted_by_silver_or_quarantine() -> None:
    bad = json.dumps({"tx_hash": "0xc", "log_index": 0, "amount_raw": "x"})
    corrupt = "{not json"
    bronze = _bronze(
        [
            ("0xa", 0, "{}"),
            ("0xa", 0, "{}"),  # bản trùng (dải ingest làm lại)
            ("0xb", 1, "{}"),
            ("0xc", 0, bad),  # khóa hợp lệ nhưng bị quarantine
            (None, None, corrupt),  # không parse được
        ]
    )
    result = check_bronze_accounted(
        bronze, {"0xa:0", "0xb:1"}, {payload_sha256(bad), payload_sha256(corrupt)}
    )
    assert result.status == PASS
    assert (result.detail["in_silver"], result.detail["in_quarantine"]) == (2, 2)


def test_bronze_row_missing_everywhere_fails() -> None:
    bronze = _bronze([("0xa", 0, "{}"), ("0xb", 1, "{}"), ("0xb", 1, "{}")])  # 0xb bị nạp 2 lần
    result = check_bronze_accounted(bronze, {"0xa:0"}, set())
    assert result.status == FAIL
    assert result.detail["missing"] == ["0xb:1"]


# --------------------------------------------------------------------------- I2


def test_unique() -> None:
    table = pa.table({"k": ["a", "b", "c"], "v": [1, 2, 3]})
    assert check_unique(table, ["k"], "t").status == PASS
    dup = pa.table({"e": ["x", "x", "y"], "w": [1, 1, 1]})
    result = check_unique(dup, ["e", "w"], "t")
    assert result.status == FAIL
    assert result.detail["sample"] == [{"key": ["x", 1], "count": 2}]


# --------------------------------------------------------------------------- I3


def _gold() -> pa.Table:
    return pa.table(
        {
            "alert_id": ["a", "b", "c"],
            "date": ["2026-10-01", "2026-10-01", "2026-10-02"],
            "amount": pa.array([Decimal("1.5"), Decimal("2"), Decimal("3")], pa.decimal128(38, 18)),
            "value_usd": [1.5, 2.0, 3.0],
        }
    )


def test_fingerprint_ignores_row_order() -> None:
    table = _gold()
    shuffled = table.take([2, 0, 1])
    assert fingerprint(table, ["alert_id"], "date") == fingerprint(shuffled, ["alert_id"], "date")
    assert set(fingerprint(table, ["alert_id"], "date")) == {"2026-10-01", "2026-10-02"}


def test_fingerprint_detects_changed_partition_only() -> None:
    before = fingerprint(_gold(), ["alert_id"], "date")
    changed = _gold().set_column(3, "value_usd", pa.array([1.5, 2.0, 3.0001]))
    result = compare_fingerprints("gold_alerts", before, fingerprint(changed, ["alert_id"], "date"))
    assert result.status == FAIL
    assert result.detail["changed"] == ["2026-10-02"]
    same = compare_fingerprints("gold_alerts", before, fingerprint(_gold(), ["alert_id"], "date"))
    assert same.status == PASS


def test_fingerprint_detects_lost_row() -> None:
    before = fingerprint(_gold(), ["alert_id"], "date")
    after = fingerprint(_gold().take([0, 2]), ["alert_id"], "date")
    assert compare_fingerprints("g", before, after).detail["changed"] == ["2026-10-01"]


# --------------------------------------------------------------------------- I4, I5


def test_served_matches_gold() -> None:
    gold = {"a": "final", "b": "retracted", "c": "final", "d": "final"}
    served = {"a": "final", "b": "final", "c": "provisional"}
    result = check_served_matches_gold(gold, served)
    assert result.status == FAIL
    assert result.detail["downgraded"] == ["c"]
    assert result.detail["unpublished"] == ["d"]
    assert result.detail["state_mismatch"] == ["b"]
    assert check_served_matches_gold({"a": "final"}, {"a": "final", "z": "provisional"}).status == (
        PASS
    )


def test_converged() -> None:
    provisional = {"old": 900, "new": 1_100}
    result = check_converged(provisional, through_ts=1_000)
    assert result.status == FAIL
    assert result.detail["unreconciled"] == ["old"]
    assert result.detail["not_yet_final"] == 1
    assert check_converged({"new": 1_100}, through_ts=1_000).status == PASS
    assert check_converged({}, through_ts=None).status == SKIP
