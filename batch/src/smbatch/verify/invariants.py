"""Logic thuần cho các bất biến dữ liệu I1–I5 — đầu vào là cấu trúc Python / pyarrow, không I/O.

Mỗi hàm trả về một ``CheckResult``. Trạng thái:

- ``PASS`` — bất biến đúng.
- ``FAIL`` — vi phạm: mất, trùng, sai lệch hoặc hạ cấp dữ liệu.
- ``PENDING`` — chưa vi phạm nhưng pipeline chưa chạy tới (ví dụ dải đã ingest chưa nạp bronze).
- ``SKIP`` — thiếu nguồn để kiểm (bảng chưa tồn tại, không có Postgres).
"""

from __future__ import annotations

import hashlib
import json
from collections import Counter
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal
from typing import Any

import pyarrow as pa

PASS, FAIL, PENDING, SKIP = "PASS", "FAIL", "PENDING", "SKIP"
FINAL_STATES = ("final", "retracted")
SAMPLE = 5  # số ví dụ vi phạm in kèm kết quả


@dataclass(frozen=True)
class CheckResult:
    invariant: str
    name: str
    status: str
    detail: dict[str, Any] = field(default_factory=dict)

    @property
    def failed(self) -> bool:
        return self.status == FAIL


@dataclass(frozen=True)
class IngestRange:
    from_block: int
    to_block: int
    status: str
    rows: int


def skipped(invariant: str, name: str, reason: str) -> CheckResult:
    return CheckResult(invariant, name, SKIP, {"reason": reason})


# --------------------------------------------------------------------------- I1 đầy đủ


def check_range_coverage(ranges: Iterable[IngestRange], start_block: int | None) -> CheckResult:
    """Các dải ``done`` phải nối liền từ ``start_block``: không hở, không chồng lấn.

    Dải ``leased`` nằm sau dải ``done`` cuối là việc đang làm (PENDING); hở *giữa* các dải
    ``done`` là mất dữ liệu (FAIL) — con trỏ ``committed_through`` sẽ không bao giờ vượt qua nó.
    """
    ordered = sorted(ranges, key=lambda r: r.from_block)
    done = [r for r in ordered if r.status == "done"]
    if not done:
        return CheckResult("I1", "range_coverage", PENDING, {"done_ranges": 0})
    gaps: list[tuple[int, int]] = []
    overlaps: list[tuple[int, int]] = []
    expected = start_block if start_block is not None else done[0].from_block
    for r in done:
        if r.from_block > expected:
            gaps.append((expected, r.from_block - 1))
        elif r.from_block < expected:
            overlaps.append((r.from_block, expected - 1))
        expected = max(expected, r.to_block + 1)
    leased = [r for r in ordered if r.status != "done"]
    status = FAIL if gaps or overlaps else (PENDING if leased else PASS)
    return CheckResult(
        "I1",
        "range_coverage",
        status,
        {
            "done_ranges": len(done),
            "covered_through": expected - 1,
            "leased_ranges": len(leased),
            "gaps": gaps[:SAMPLE],
            "gap_count": len(gaps),
            "overlaps": overlaps[:SAMPLE],
        },
    )


def check_ingest_vs_bronze(
    ingested: Mapping[int, int], loaded: Mapping[int, int], bronze: Mapping[int, int]
) -> CheckResult:
    """Số transfer theo dải: ingest (``ingest_ranges.rows``) = bronze (dòng phân biệt).

    ``loaded`` là ``bronze_loads.rows`` — dải đã ingest mà chưa có trong ``loaded`` là PENDING
    (loader chưa chạy tới). Dải đã nạp mà số dòng bronze khác số đã ingest là FAIL. ``bronze``
    đếm theo (trang, vị trí) nên nạp lại một dải (loader chết giữa chừng) không bị tính trùng.
    """
    mismatched: list[dict[str, int]] = []
    pending = 0
    for from_block, rows in sorted(ingested.items()):
        if from_block not in loaded:
            pending += 1
            continue
        in_bronze = bronze.get(from_block, 0)
        if in_bronze != rows:
            mismatched.append({"from_block": from_block, "ingested": rows, "bronze": in_bronze})
    orphans = sorted(set(bronze) - set(ingested))
    status = FAIL if mismatched or orphans else (PENDING if pending else PASS)
    return CheckResult(
        "I1",
        "ingest_vs_bronze",
        status,
        {
            "ranges": len(ingested),
            "ingested_rows": sum(ingested.values()),
            "bronze_rows": sum(bronze.values()),
            "pending_load": pending,
            "mismatched": mismatched[:SAMPLE],
            "mismatched_count": len(mismatched),
            "bronze_without_ingest": orphans[:SAMPLE],
        },
    )


def payload_sha256(payload: str) -> str:
    """Khóa quarantine — trùng với ``sha2(payload, 256)`` của Spark (hex thường, UTF-8)."""
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def check_bronze_accounted(
    bronze: pa.Table, silver_keys: set[str], quarantine_keys: set[str]
) -> CheckResult:
    """Mọi dòng bronze phải có mặt ở silver (theo ``tx_hash:log_index``) hoặc quarantine
    (theo ``sha256(payload)``) — không bản ghi nào biến mất im lặng giữa bronze và silver.

    ``bronze`` cần các cột ``tx_hash``, ``log_index``, ``payload``. Dòng trùng nhau (cùng khóa)
    chỉ cần một bản có mặt.
    """
    missing: list[str] = []
    in_silver = in_quarantine = 0
    seen: set[str] = set()
    for row in bronze.select(["tx_hash", "log_index", "payload"]).to_pylist():
        key = (
            f"{row['tx_hash']}:{row['log_index']}"
            if row["tx_hash"] is not None and row["log_index"] is not None
            else None
        )
        if key is not None and key in silver_keys:
            if key not in seen:
                seen.add(key)
                in_silver += 1
            continue
        digest = payload_sha256(row["payload"] or "")
        if digest in quarantine_keys:
            if digest not in seen:
                seen.add(digest)
                in_quarantine += 1
            continue
        label = key or f"sha256:{digest[:16]}"
        if label not in seen:
            seen.add(label)
            missing.append(label)
    return CheckResult(
        "I1",
        "bronze_accounted",
        FAIL if missing else PASS,
        {
            "bronze_rows": bronze.num_rows,
            "in_silver": in_silver,
            "in_quarantine": in_quarantine,
            "missing": missing[:SAMPLE],
            "missing_count": len(missing),
        },
    )


# --------------------------------------------------------------------------- I2 duy nhất


def check_unique(table: pa.Table, keys: list[str], name: str) -> CheckResult:
    """``count(*) = count(distinct keys)``."""
    counts = Counter(zip(*(table.column(k).to_pylist() for k in keys), strict=True))
    duplicates = {k: n for k, n in counts.items() if n > 1}
    sample = [{"key": list(k), "count": n} for k, n in list(duplicates.items())[:SAMPLE]]
    return CheckResult(
        "I2",
        name,
        FAIL if duplicates else PASS,
        {
            "rows": table.num_rows,
            "distinct": len(counts),
            "duplicate_keys": len(duplicates),
            "sample": sample,
        },
    )


# --------------------------------------------------------------------------- I3 tất định


def _canonical(value: Any) -> Any:
    if isinstance(value, Decimal):
        return format(value.normalize(), "f")
    if isinstance(value, float):
        return repr(value)
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    return value


def fingerprint(
    table: pa.Table,
    keys: list[str],
    partition: str | None = None,
    exclude: Iterable[str] = (),
) -> dict[str, dict[str, Any]]:
    """Dấu vân tay theo partition: ``{partition: {"rows": n, "sha256": h}}``.

    Sắp theo khóa rồi băm từng dòng (JSON có thứ tự cột cố định) ⇒ không phụ thuộc thứ tự file
    hay số lô đã ghi. Hai lần chạy cùng đầu vào phải cho cùng kết quả (I3).
    """
    columns = sorted(c for c in table.column_names if c not in set(exclude))
    ordered = table.sort_by([(k, "ascending") for k in keys]) if table.num_rows else table
    hashes: dict[str, Any] = {}
    rows: Counter[str] = Counter()
    for row in ordered.select(columns).to_pylist():
        part = str(row[partition]) if partition else "_all"
        line = json.dumps([_canonical(row[c]) for c in columns], separators=(",", ":"))
        hashes.setdefault(part, hashlib.sha256()).update(line.encode("utf-8") + b"\n")
        rows[part] += 1
    return {p: {"rows": rows[p], "sha256": hashes[p].hexdigest()} for p in sorted(hashes)}


def compare_fingerprints(
    name: str, before: Mapping[str, Mapping[str, Any]], after: Mapping[str, Mapping[str, Any]]
) -> CheckResult:
    """So hai dấu vân tay cùng một bảng — khác ở partition nào là FAIL ở partition đó."""
    changed = [p for p in sorted(set(before) | set(after)) if before.get(p) != after.get(p)]
    return CheckResult(
        "I3",
        name,
        FAIL if changed else PASS,
        {
            "partitions": len(set(before) | set(after)),
            "changed": changed[:SAMPLE],
            "changed_count": len(changed),
        },
    )


# --------------------------------------------------------------------------- I4 không hạ cấp


def check_served_matches_gold(gold: Mapping[str, str], served: Mapping[str, str]) -> CheckResult:
    """Kho phục vụ phải có mọi alert của gold với đúng trạng thái đã chốt.

    - ``downgraded``: gold ``final``/``retracted`` nhưng kho phục vụ còn ``provisional``.
    - ``unpublished``: có trong gold, không có trong kho phục vụ.
    - ``state_mismatch``: cả hai đã chốt nhưng khác nhau (ví dụ gold rút lại, kho còn ``final``).
    """
    downgraded: list[str] = []
    unpublished: list[str] = []
    mismatch: list[str] = []
    for alert_id, state in gold.items():
        served_state = served.get(alert_id)
        if served_state is None:
            unpublished.append(alert_id)
        elif served_state not in FINAL_STATES:
            downgraded.append(alert_id)
        elif served_state != state:
            mismatch.append(alert_id)
    failed = downgraded or unpublished or mismatch
    return CheckResult(
        "I4",
        "served_matches_gold",
        FAIL if failed else PASS,
        {
            "gold_alerts": len(gold),
            "downgraded": downgraded[:SAMPLE],
            "downgraded_count": len(downgraded),
            "unpublished": unpublished[:SAMPLE],
            "unpublished_count": len(unpublished),
            "state_mismatch": mismatch[:SAMPLE],
            "state_mismatch_count": len(mismatch),
        },
    )


# --------------------------------------------------------------------------- I5 hội tụ


def check_converged(provisional: Mapping[str, int], through_ts: int | None) -> CheckResult:
    """Sau đối soát, không còn ``provisional`` có ``block_time ≤ through_ts`` (khoảng đã chốt).

    ``provisional`` mới hơn ``through_ts`` là bình thường (batch chưa chốt tới) — chỉ đếm.
    """
    if through_ts is None:
        return skipped("I5", "converged", "chưa có through_ts (silver rỗng)")
    stale = sorted(a for a, ts in provisional.items() if ts <= through_ts)
    return CheckResult(
        "I5",
        "converged",
        FAIL if stale else PASS,
        {
            "through_ts": through_ts,
            "provisional_total": len(provisional),
            "unreconciled": stale[:SAMPLE],
            "unreconciled_count": len(stale),
            "not_yet_final": len(provisional) - len(stale),
        },
    )
