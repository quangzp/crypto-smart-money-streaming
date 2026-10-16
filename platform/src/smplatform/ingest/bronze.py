"""Bronze layer — Delta Lake trên MinIO (AD3), partition theo ``date`` (T1.6).

Ghi theo Delta protocol chuẩn nên cả delta-rs (đường util này) lẫn Spark (T2.3
streaming, T2.4 batch) đọc được cùng một bảng. Bronze immutable: chỉ append,
đọc lại phiên cũ qua ``version`` (time travel). Storage: local FS cho dev/test,
``s3://`` tới MinIO khi đặt ``MINIO_ENDPOINT``.
"""

from __future__ import annotations

import json
import os
from collections.abc import Iterable, Mapping
from datetime import UTC, datetime
from typing import Any

import pyarrow as pa
import pyarrow.dataset as pads
from deltalake import DeltaTable, write_deltalake

from smplatform.contracts.transfer import Transfer, parse_transfer

BRONZE_PARTITION_COLUMN = "date"

BRONZE_ARROW_SCHEMA = pa.schema(
    [
        ("schema_version", pa.string()),
        ("tx_hash", pa.string()),
        ("log_index", pa.int64()),
        ("block_number", pa.int64()),
        ("block_time", pa.int64()),
        ("from_address", pa.string()),
        ("to_address", pa.string()),
        ("token_symbol", pa.string()),
        ("token_address", pa.string()),
        ("amount", pa.decimal128(38, 18)),
        ("amount_raw", pa.string()),
        ("price_usd", pa.float64()),
        ("value_usd", pa.float64()),
        ("source", pa.string()),
        ("date", pa.string()),
    ]
)


# Bronze v2 (2026-10-16): suy ra từ raw zone, 1 dòng / transfer, KHÔNG lọc — bản hỏng vẫn giữ để
# silver đưa vào quarantine. ``payload`` = JSON của phần tử như Data API trả về; cột typed là
# best-effort (null nếu kiểu sai) để partition/tra cứu; metadata trỏ về trang raw nguồn.
BRONZE_V2_SCHEMA = pa.schema(
    [
        ("payload", pa.string()),
        ("tx_hash", pa.string()),
        ("log_index", pa.int64()),
        ("block_number", pa.int64()),
        ("block_time", pa.int64()),
        ("source_from_block", pa.int64()),
        ("source_to_block", pa.int64()),
        ("source_page", pa.int32()),
        ("record_index", pa.int32()),
        ("date", pa.string()),
    ]
)
UNKNOWN_DATE = "unknown"


def _int_or_none(value: Any) -> int | None:
    return value if isinstance(value, int) and not isinstance(value, bool) else None


def bronze_rows_from_page(page_text: str, from_block: int, to_block: int, page: int) -> list[dict]:
    """Một trang raw (JSON envelope ``/v3/transfers``) → các dòng bronze v2, không kiểm tra gì.

    Trang không parse được hoặc thiếu mảng ``transfers`` ⇒ một dòng với ``payload`` = nội dung
    trang (``record_index = -1``) để silver đưa vào quarantine — không mất dấu vết.
    """
    meta = {"source_from_block": from_block, "source_to_block": to_block, "source_page": page}
    try:
        envelope = json.loads(page_text)
        transfers = envelope.get("transfers") if isinstance(envelope, dict) else None
    except ValueError:
        transfers = None
    if not isinstance(transfers, list):
        return [{**_typed({}), **meta, "payload": page_text, "record_index": -1}]
    rows = []
    for index, element in enumerate(transfers):
        fields = element if isinstance(element, dict) else {}
        payload = json.dumps(element, separators=(",", ":"), ensure_ascii=False)
        rows.append({**_typed(fields), **meta, "payload": payload, "record_index": index})
    return rows


def _typed(fields: dict) -> dict:
    tx_hash = fields.get("tx_hash")
    block_time = _int_or_none(fields.get("block_time"))
    return {
        "tx_hash": tx_hash if isinstance(tx_hash, str) else None,
        "log_index": _int_or_none(fields.get("log_index")),
        "block_number": _int_or_none(fields.get("block_number")),
        "block_time": block_time,
        "date": (
            datetime.fromtimestamp(block_time, tz=UTC).date().isoformat()
            if block_time is not None and block_time >= 0
            else UNKNOWN_DATE
        ),
    }


def bronze_record(transfer: Transfer) -> dict[str, Any]:
    """Transfer v1 → row bronze; ``date`` là ngày UTC suy ra từ ``block_time``."""
    record = transfer.model_dump()
    record["date"] = datetime.fromtimestamp(transfer.block_time, tz=UTC).date().isoformat()
    return record


def parse_records(raws: Iterable[str | bytes]) -> list[dict[str, Any]]:
    """Parse + validate chuỗi JSON qua contract; row sai schema bị từ chối kèm lý do."""
    return [bronze_record(parse_transfer(raw)) for raw in raws]


def storage_options_from_env(env: Mapping[str, str] | None = None) -> dict[str, str] | None:
    """delta-rs storage options cho MinIO/S3 từ env; None → local FS (dev/test)."""
    environ = os.environ if env is None else env
    endpoint = environ.get("MINIO_ENDPOINT")
    if not endpoint:
        return None
    options: dict[str, str] = {
        "AWS_ENDPOINT": endpoint,
        "AWS_ACCESS_KEY_ID": environ.get("MINIO_ROOT_USER", "minioadmin"),
        "AWS_SECRET_ACCESS_KEY": environ.get("MINIO_ROOT_PASSWORD", "minioadmin"),
        "AWS_ALLOW_HTTP": environ.get("MINIO_ALLOW_HTTP", "true"),
        "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
    }
    region = environ.get("AWS_REGION")
    if region:
        options["AWS_REGION"] = region
    return options


def write_bronze(
    records: Iterable[dict[str, Any]],
    base_uri: str,
    *,
    storage_options: Mapping[str, str] | None = None,
    mode: str = "append",
    schema: pa.Schema = BRONZE_ARROW_SCHEMA,
) -> int:
    """Ghi rows vào bảng bronze, tự tạo bảng + partition lần đầu. Trả về số row."""
    rows = list(records)
    if not rows:
        return 0
    table = pa.Table.from_pylist(rows, schema=schema)
    write_deltalake(
        base_uri,
        table,
        mode=mode,
        partition_by=[BRONZE_PARTITION_COLUMN],
        storage_options=dict(storage_options) if storage_options else None,
    )
    return table.num_rows


def read_bronze(
    base_uri: str,
    *,
    storage_options: Mapping[str, str] | None = None,
    date: str | None = None,
    version: int | None = None,
) -> list[dict[str, Any]]:
    """Đọc bronze; ``version`` cho time travel, ``date`` lọc partition."""
    dt = DeltaTable(
        base_uri,
        version=version,
        storage_options=dict(storage_options) if storage_options else None,
    )
    expr = pads.field(BRONZE_PARTITION_COLUMN) == date if date is not None else None
    return dt.to_pyarrow_dataset().to_table(filter=expr).to_pylist()


def bronze_sort_key(record: Mapping[str, Any]) -> tuple[int, int, str]:
    """Thứ tự deterministic khi so sánh: (block_number, log_index, tx_hash)."""
    return (record["block_number"], record["log_index"], record["tx_hash"])
