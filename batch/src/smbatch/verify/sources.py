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
from smbatch.verify.parity import AlertView


def _delta_uri(uri: str) -> str:
    """Đường dẫn Spark ``s3a://`` (lake Real-time) → ``s3://`` cho delta-rs."""
    return "s3://" + uri[len("s3a://") :] if uri.startswith("s3a://") else uri


def read_delta(uri: str, columns: list[str] | None = None) -> pa.Table | None:
    uri = _delta_uri(uri)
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


# --------------------------------------------------------------------------- D2 đối chiếu luật


def _ids(table: pa.Table) -> list[str]:
    return [
        f"{tx}:{int(li)}"
        for tx, li in zip(
            table.column("tx_hash").to_pylist(), table.column("log_index").to_pylist(), strict=True
        )
    ]


def realtime_alerts(uri: str) -> dict[str, AlertView] | None:
    """Gold ``alerts`` của luồng Real-time (``smplatform``: ``<LAKE_ROOT>/gold/alerts``)."""
    table = read_delta(uri, ["tx_hash", "log_index", "severity", "value_usd", "to_address"])
    if table is None:
        return None
    rows = zip(
        _ids(table),
        table.column("severity").to_pylist(),
        table.column("value_usd").to_pylist(),
        table.column("to_address").to_pylist(),
        strict=True,
    )
    return {aid: AlertView(sev, value, to) for aid, sev, value, to in rows}


def batch_alerts(uri: str) -> dict[str, AlertView] | None:
    """Gold ``alerts`` của Batching — chỉ dòng ``final`` (``retracted`` không còn là alert)."""
    columns = ["alert_id", "severity", "value_usd", "to_address", "detection_rule", "signal_state"]
    table = read_delta(uri, columns)
    if table is None:
        return None
    table = table.filter(pc.equal(table.column("signal_state"), "final"))
    rows = zip(*(table.column(c).to_pylist() for c in columns[:-1]), strict=True)
    return {aid: AlertView(sev, value, to, rule) for aid, sev, value, to, rule in rows}


def silver_values(uri: str, ids: set[str]) -> dict[str, float] | None:
    """``alert_id → value_usd`` trong silver cho các ``ids`` cần tra (lọc theo ``tx_hash``)."""
    if not ids:
        return {}
    uri, options = _delta_uri(uri), storage_options_from_env()
    if not DeltaTable.is_deltatable(uri, storage_options=options):
        return None
    hashes = pa.array(sorted({aid.rsplit(":", 1)[0] for aid in ids}))
    table = (
        DeltaTable(uri, storage_options=options)
        .to_pyarrow_dataset()
        .to_table(
            columns=["tx_hash", "log_index", "value_usd"],
            filter=pc.field("tx_hash").isin(hashes),
        )
    )
    values = table.column("value_usd").to_pylist()
    return {aid: v for aid, v in zip(_ids(table), values, strict=True) if aid in ids}
