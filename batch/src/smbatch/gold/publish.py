"""Gold ``final`` → Postgres kho phục vụ (luồng Batching, T3.3c phần nền).

Đọc ba bảng gold Delta (``alerts``, ``netflow``, ``netflow_by_token``) bằng delta-rs — không
cần JVM — rồi upsert idempotent vào Postgres, **cấm hạ cấp** ``final → provisional``
(``smbatch.serve.store``). Chạy lại bao nhiêu lần cũng được.

Chạy:
    python -m smbatch.gold.publish --gold-uri s3://lakehouse/lake/batch/gold

Cấu hình: ``GOLD_URI``, ``POSTGRES_DSN``, ``MINIO_*``.
"""

from __future__ import annotations

import argparse
import logging
import os
import sys

from deltalake import DeltaTable

from smbatch.envfile import load_env_file
from smbatch.ingest.bronze import storage_options_from_env
from smbatch.postgres import connect
from smbatch.serve.store import TABLES, Table, ensure_store, upsert_rows

logger = logging.getLogger(__name__)

DEFAULT_GOLD_URI = "data/lake/batch/gold"
BATCH_ROWS = 50_000


def _rows(delta: DeltaTable, table: Table):
    """Dòng gold theo thứ tự cột của bảng phục vụ, từng lô để bound bộ nhớ."""
    dataset = delta.to_pyarrow_dataset()
    for batch in dataset.to_batches(columns=list(table.columns), batch_size=BATCH_ROWS):
        columns = [batch.column(name).to_pylist() for name in table.columns]
        yield from zip(*columns, strict=True)


def publish_gold(conn, gold_uri: str) -> dict[str, int]:
    """Đẩy mọi bảng gold hiện có lên Postgres; trả về số dòng gửi lên theo bảng."""
    ensure_store(conn)
    options = storage_options_from_env()
    sent: dict[str, int] = {}
    for table in TABLES:
        uri = f"{gold_uri.rstrip('/')}/{table.name}"
        if not DeltaTable.is_deltatable(uri, storage_options=options):
            logger.warning("gold chưa có bảng %s (%s) — bỏ qua", table.name, uri)
            sent[table.name] = 0
            continue
        delta = DeltaTable(uri, storage_options=options)
        sent[table.name] = upsert_rows(conn, table, _rows(delta, table))
    return sent


def main(argv: list[str] | None = None) -> int:
    load_env_file()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--gold-uri", default=os.environ.get("GOLD_URI", DEFAULT_GOLD_URI))
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    with connect() as conn:
        sent = publish_gold(conn, args.gold_uri)
    print(f"[gold-publish] {sent}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
