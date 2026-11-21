"""Đọc dữ liệu cho bộ kiểm bất biến: bảng Delta (delta-rs, local hoặc S3/R2) và Postgres.

Chỉ đọc, không ghi gì vào lake. Bảng hoặc relation chưa tồn tại ⇒ trả ``None`` để check báo SKIP
thay vì ném lỗi (kiểm được cả khi pipeline mới chạy một phần).
"""

from __future__ import annotations

from collections import Counter

import pyarrow as pa
import pyarrow.compute as pc
from deltalake import DeltaTable

from smbatch.ingest.bronze import storage_options_from_env
from smbatch.verify.invariants import IngestRange


def read_delta(uri: str, columns: list[str] | None = None) -> pa.Table | None:
    options = storage_options_from_env()
    if not DeltaTable.is_deltatable(uri, storage_options=options):
        return None
    dataset = DeltaTable(uri, storage_options=options).to_pyarrow_dataset()
    return dataset.to_table(columns=columns)


def bronze_counts_by_range(bronze: pa.Table) -> dict[int, int]:
    """Số dòng bronze **phân biệt** theo dải nguồn — khóa (trang, vị trí trong trang)."""
    seen = set(
        zip(
            bronze.column("source_from_block").to_pylist(),
            bronze.column("source_page").to_pylist(),
            bronze.column("record_index").to_pylist(),
            strict=True,
        )
    )
    return dict(Counter(from_block for from_block, _, _ in seen))


def max_block_time(silver: pa.Table | None) -> int | None:
    if silver is None or silver.num_rows == 0:
        return None
    value = pc.max(silver.column("block_time")).as_py()
    return None if value is None else int(value)


def _relation_exists(cur, name: str) -> bool:
    cur.execute("SELECT to_regclass(%s) AS t", (name,))
    return cur.fetchone()["t"] is not None


def ingest_ranges(conn, stream: str) -> tuple[list[IngestRange], int | None] | None:
    with conn.cursor() as cur:
        if not _relation_exists(cur, "ingest_ranges"):
            return None
        cur.execute("SELECT start_block FROM ingest_streams WHERE stream = %s", (stream,))
        row = cur.fetchone()
        start = None if row is None else int(row["start_block"])
        cur.execute(
            "SELECT from_block, to_block, status, rows FROM ingest_ranges WHERE stream = %s",
            (stream,),
        )
        ranges = [
            IngestRange(int(r["from_block"]), int(r["to_block"]), r["status"], int(r["rows"]))
            for r in cur.fetchall()
        ]
    return ranges, start


def bronze_loads(conn, stream: str) -> dict[int, int] | None:
    with conn.cursor() as cur:
        if not _relation_exists(cur, "bronze_loads"):
            return None
        cur.execute("SELECT from_block, rows FROM bronze_loads WHERE stream = %s", (stream,))
        return {int(r["from_block"]): int(r["rows"]) for r in cur.fetchall()}


def cassandra_served(serving, silver: pa.Table) -> tuple[dict[str, str], dict[str, int]]:
    """Kho Cassandra (Lambda D1) trong khoảng ngày của silver.

    Trả về ``(alert_id → trạng thái đã chốt, alert_id → ts của provisional chưa có bản chốt)``.
    """
    from smbatch.serve.cassandra import alert_id, days_between

    lo = pc.min(silver.column("block_time")).as_py()
    hi = pc.max(silver.column("block_time")).as_py()
    days = days_between(int(lo), int(hi))
    finals = {alert_id(r): r["signal_state"] for r in serving.final_alerts(days)}
    unresolved = {
        alert_id(r): int(r["ts"])
        for r in serving.provisional_alerts(days)
        if alert_id(r) not in finals
    }
    return finals, unresolved


def served_alerts(conn) -> dict[str, tuple[str, int]] | None:
    """Kho phục vụ Postgres: ``alert_id → (signal_state, block_time)``."""
    with conn.cursor() as cur:
        if not _relation_exists(cur, "alerts"):
            return None
        cur.execute("SELECT alert_id, signal_state, block_time FROM alerts")
        return {r["alert_id"]: (r["signal_state"], int(r["block_time"])) for r in cur.fetchall()}
