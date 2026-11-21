"""Cổng chất lượng silver → gold (``tasks/fault-tolerance-plan.md`` D6).

Trước đây tỉ lệ quarantine vượt ngưỡng (nguồn đổi schema, bảng giá thiếu ngày) chỉ in cảnh báo; gold
vẫn tính và publish trên silver thiếu một phần ⇒ số liệu sai mà trông như đúng. Giờ:

1. Mỗi lượt silver (có dữ liệu mới) ghi **một dòng** vào bảng Delta ``quality_runs``: số dòng,
   quarantine theo lý do, bản muộn, trạng thái ``PASS`` | ``BLOCKED`` (theo
   ``evaluate_quarantine``).
2. Cổng = dòng mới nhất. ``BLOCKED`` ⇒ silver thoát mã ``EXIT_QUALITY_GATE`` ⇒ DAG dừng trước gold.
   Ghi vào bảng (không chỉ mã thoát) để **chạy lại không lách được cổng**: lượt chạy lại không có
   dữ liệu mới thì không ghi dòng nào, dòng ``BLOCKED`` vẫn là mới nhất.
3. Mở cổng có chủ đích: ``python -m smbatch.verify gate --accept-quarantine --note "..."`` thêm
   dòng ``ACCEPTED`` (giữ nguyên số liệu, kèm ghi chú: ai, vì sao). Hoặc sửa nguồn rồi dựng lại
   silver ⇒ lượt mới ``PASS``.

Gốc dữ liệu vẫn ở bronze + raw nên chặn không làm mất gì; chỉ hoãn việc đưa số sai ra ngoài.
"""

from __future__ import annotations

import json
import time
from collections import Counter
from collections.abc import Mapping
from dataclasses import dataclass, field

import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

from smbatch.rules.quarantine_monitor import QualityAlert

PASS, BLOCKED, ACCEPTED = "PASS", "BLOCKED", "ACCEPTED"
OPEN_STATES = (PASS, ACCEPTED)
EXIT_QUALITY_GATE = 3
DEFAULT_QUALITY_URI = "data/lake/batch/silver/quality_runs"

QUALITY_SCHEMA = pa.schema(
    [
        ("run_at", pa.int64()),
        ("seq", pa.int64()),
        ("rows", pa.int64()),
        ("quarantined", pa.int64()),
        ("by_reason", pa.string()),
        ("late_rows", pa.int64()),
        ("status", pa.string()),
        ("alerts", pa.string()),
        ("note", pa.string()),
    ]
)


@dataclass
class RunTotals:
    """Cộng dồn qua các micro-batch của một lượt silver."""

    rows: int = 0
    by_reason: Counter = field(default_factory=Counter)
    late_rows: int = 0

    def add(self, rows: int, by_reason: Mapping[str, int], late_rows: int = 0) -> None:
        self.rows += rows
        self.by_reason.update(by_reason)
        self.late_rows += late_rows

    @property
    def quarantined(self) -> int:
        return sum(self.by_reason.values())

    @property
    def empty(self) -> bool:
        return self.rows == 0 and self.quarantined == 0


def _uri(uri: str) -> str:
    return "s3://" + uri[len("s3a://") :] if uri.startswith("s3a://") else uri


def read_runs(uri: str, storage_options: Mapping[str, str] | None = None) -> list[dict]:
    """Mọi dòng ``quality_runs``, cũ trước mới sau — theo ``seq`` (thứ tự append), không theo
    ``run_at``: đồng hồ các máy chạy job có thể lệch, ``seq`` thì không (một writer, D7)."""
    uri = _uri(uri)
    options = dict(storage_options) if storage_options else None
    if not DeltaTable.is_deltatable(uri, storage_options=options):
        return []
    rows = DeltaTable(uri, storage_options=options).to_pyarrow_dataset().to_table().to_pylist()
    return sorted(rows, key=lambda r: r["seq"])


def latest(uri: str, storage_options: Mapping[str, str] | None = None) -> dict | None:
    runs = read_runs(uri, storage_options)
    return runs[-1] if runs else None


def is_open(record: dict | None) -> bool:
    """Chưa có lượt nào (silver mới) cũng là mở: không có gì để chặn."""
    return record is None or record["status"] in OPEN_STATES


def _append(uri: str, record: dict, storage_options: Mapping[str, str] | None) -> dict:
    runs = read_runs(uri, storage_options)
    record = {**record, "seq": (runs[-1]["seq"] + 1) if runs else 0}
    write_deltalake(
        _uri(uri),
        pa.Table.from_pylist([record], schema=QUALITY_SCHEMA),
        mode="append",
        storage_options=dict(storage_options) if storage_options else None,
    )
    return record


def record_run(
    uri: str,
    totals: RunTotals,
    alerts: list[QualityAlert],
    storage_options: Mapping[str, str] | None = None,
    now: int | None = None,
) -> dict | None:
    """Ghi kết quả một lượt silver; lượt rỗng không ghi (để không che dòng ``BLOCKED``)."""
    if totals.empty:
        return None
    return _append(
        uri,
        {
            "run_at": int(time.time()) if now is None else now,
            "rows": totals.rows,
            "quarantined": totals.quarantined,
            "by_reason": json.dumps(dict(sorted(totals.by_reason.items()))),
            "late_rows": totals.late_rows,
            "status": BLOCKED if alerts else PASS,
            "alerts": json.dumps([a.message() for a in alerts], ensure_ascii=False),
            "note": None,
        },
        storage_options,
    )


def accept(
    uri: str,
    note: str,
    storage_options: Mapping[str, str] | None = None,
    now: int | None = None,
) -> dict:
    """Mở cổng có chủ đích cho dòng ``BLOCKED`` mới nhất (ghi lại ai/vì sao trong ``note``)."""
    if not note.strip():
        raise ValueError("--accept-quarantine cần --note: ghi rõ vì sao chấp nhận")
    current = latest(uri, storage_options)
    if current is None or current["status"] != BLOCKED:
        raise ValueError("cổng không bị chặn — không có gì để chấp nhận")
    return _append(
        uri,
        {
            **current,
            "run_at": int(time.time()) if now is None else now,
            "status": ACCEPTED,
            "note": note,
        },
        storage_options,
    )
