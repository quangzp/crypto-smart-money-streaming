"""Manifest gold — một snapshot nhất quán cho mọi bảng gold (``tasks/fault-tolerance-plan.md`` D5).

Gold ghi ba bảng lần lượt (``alerts`` → ``netflow`` → ``netflow_by_token``), mỗi bảng một commit
Delta riêng. Người đọc bảng "mới nhất" giữa chừng (hoặc sau khi gold chết giữa chừng) thấy
``alerts`` mới mà ``netflow`` cũ. Silver cũng có thể đã tiến thêm sau lúc gold đọc ⇒ ``finalize``
lấy ``through_ts`` của silver *hiện tại* sẽ rút lại nhầm alert mà gold chưa từng xét.

Cách giải: gold đọc silver ở **một version cố định**, ghi xong mọi bảng rồi mới append **một dòng**
vào ``<gold>/_manifest``: version silver đã dùng, khoảng ``block_time`` của snapshot đó, version
Delta của từng bảng gold. Dòng manifest là dấu commit của cả lượt gold:

- Chưa có dòng mới ⇒ người đọc vẫn dùng snapshot cũ (đọc bảng ``AS OF`` version trong manifest).
- Gold chết giữa chừng ⇒ không có dòng mới; chạy lại MERGE idempotent rồi mới ghi dòng.

``publish``, ``finalize`` (và ``verify``) đọc qua ``read_latest`` + ``open_table``.
"""

from __future__ import annotations

import time
from collections.abc import Mapping
from dataclasses import dataclass, field

import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

MANIFEST_TABLE = "_manifest"
GOLD_TABLES = ("alerts", "netflow", "netflow_by_token")

MANIFEST_SCHEMA = pa.schema(
    [
        ("run_id", pa.string()),
        ("seq", pa.int64()),
        ("created_at", pa.int64()),
        ("silver_version", pa.int64()),
        ("silver_min_ts", pa.int64()),
        ("silver_max_ts", pa.int64()),
        *[(f"{name}_version", pa.int64()) for name in GOLD_TABLES],
    ]
)


@dataclass(frozen=True)
class Manifest:
    run_id: str
    silver_version: int
    silver_min_ts: int | None
    silver_max_ts: int | None
    versions: dict[str, int] = field(default_factory=dict)
    created_at: int = 0

    def as_row(self) -> dict:
        return {
            "run_id": self.run_id,
            "created_at": self.created_at or int(time.time()),
            "silver_version": self.silver_version,
            "silver_min_ts": self.silver_min_ts,
            "silver_max_ts": self.silver_max_ts,
            **{f"{name}_version": self.versions.get(name) for name in GOLD_TABLES},
        }

    @classmethod
    def from_row(cls, row: Mapping) -> Manifest:
        versions = {
            name: row[f"{name}_version"]
            for name in GOLD_TABLES
            if row.get(f"{name}_version") is not None
        }
        return cls(
            row["run_id"],
            row["silver_version"],
            row["silver_min_ts"],
            row["silver_max_ts"],
            versions,
            row["created_at"],
        )


def _uri(uri: str) -> str:
    """delta-rs dùng ``s3://`` (Spark dùng ``s3a://``)."""
    return "s3://" + uri[len("s3a://") :] if uri.startswith("s3a://") else uri


def manifest_uri(gold_uri: str) -> str:
    return f"{_uri(gold_uri).rstrip('/')}/{MANIFEST_TABLE}"


def _rows(gold_uri: str, storage_options: Mapping[str, str] | None) -> list[dict]:
    uri = manifest_uri(gold_uri)
    options = dict(storage_options) if storage_options else None
    if not DeltaTable.is_deltatable(uri, storage_options=options):
        return []
    return DeltaTable(uri, storage_options=options).to_pyarrow_dataset().to_table().to_pylist()


def write(
    gold_uri: str, manifest: Manifest, storage_options: Mapping[str, str] | None = None
) -> None:
    """Append dòng manifest — gọi **sau cùng**, khi mọi bảng gold đã commit.

    ``seq`` tăng dần theo thứ tự append (gold giữ khoá ghi, D7) — "mới nhất" theo ``seq``, không
    theo ``created_at``: đồng hồ các máy chạy gold có thể lệch.
    """
    previous = _rows(gold_uri, storage_options)
    row = {**manifest.as_row(), "seq": max((r["seq"] for r in previous), default=-1) + 1}
    write_deltalake(
        manifest_uri(gold_uri),
        pa.Table.from_pylist([row], schema=MANIFEST_SCHEMA),
        mode="append",
        storage_options=dict(storage_options) if storage_options else None,
    )


def read_latest(gold_uri: str, storage_options: Mapping[str, str] | None = None) -> Manifest | None:
    """Manifest mới nhất; ``None`` khi gold được tạo trước D5 (người đọc dùng bản mới nhất)."""
    rows = _rows(gold_uri, storage_options)
    return Manifest.from_row(max(rows, key=lambda r: r["seq"])) if rows else None


def open_table(
    gold_uri: str,
    name: str,
    manifest: Manifest | None,
    storage_options: Mapping[str, str] | None = None,
) -> DeltaTable | None:
    """Bảng gold ``name`` ở version ghi trong manifest (hoặc mới nhất nếu không có manifest)."""
    uri = f"{_uri(gold_uri).rstrip('/')}/{name}"
    options = dict(storage_options) if storage_options else None
    if not DeltaTable.is_deltatable(uri, storage_options=options):
        return None
    version = manifest.versions.get(name) if manifest is not None else None
    return DeltaTable(uri, version=version, storage_options=options)
