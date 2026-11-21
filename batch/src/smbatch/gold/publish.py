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
import json
import logging
import os
import sys

from deltalake import DeltaTable

from smbatch.envfile import load_env_file
from smbatch.gold import manifest
from smbatch.ingest.bronze import storage_options_from_env
from smbatch.postgres import connect
from smbatch.serve.store import TABLES, Table, ensure_store, upsert_rows

logger = logging.getLogger(__name__)

DEFAULT_GOLD_URI = "data/lake/batch/gold"
BATCH_ROWS = 50_000


GOLD_PUBLISH_DDL = """
CREATE TABLE IF NOT EXISTS gold_publish (
    run_id         TEXT PRIMARY KEY,
    silver_version BIGINT,
    silver_max_ts  BIGINT,
    versions       JSONB       NOT NULL,
    published_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
"""


def _rows(delta: DeltaTable, table: Table):
    """Dòng gold theo thứ tự cột của bảng phục vụ, từng lô để bound bộ nhớ."""
    dataset = delta.to_pyarrow_dataset()
    for batch in dataset.to_batches(columns=list(table.columns), batch_size=BATCH_ROWS):
        columns = [batch.column(name).to_pylist() for name in table.columns]
        yield from zip(*columns, strict=True)


def publish_gold(conn, gold_uri: str) -> dict[str, int]:
    """Đẩy snapshot gold mới nhất lên Postgres trong **một** transaction (D5).

    Snapshot = manifest ``<gold>/_manifest`` (``smbatch.gold.manifest``): mỗi bảng đọc ``AS OF``
    version ghi trong đó, nên gold đang chạy dở không lọt ra ngoài. Chết giữa chừng ⇒ rollback,
    Postgres giữ nguyên snapshot cũ; chạy lại upsert idempotent. Gold trước D5 (chưa có manifest)
    ⇒ đọc bản mới nhất như cũ. Ghi kèm một dòng ``gold_publish`` (snapshot nào đã ra ngoài).
    """
    ensure_store(conn)
    options = storage_options_from_env()
    snapshot = manifest.read_latest(gold_uri, options)
    if snapshot is None:
        logger.warning("gold chưa có manifest (trước D5) — publish bản mới nhất của từng bảng")
    sent: dict[str, int] = {}
    try:
        with conn.cursor() as cur:
            cur.execute(GOLD_PUBLISH_DDL)
        for table in TABLES:
            delta = manifest.open_table(gold_uri, table.name, snapshot, options)
            if delta is None:
                logger.warning("gold chưa có bảng %s — bỏ qua", table.name)
                sent[table.name] = 0
                continue
            sent[table.name] = upsert_rows(conn, table, _rows(delta, table), commit=False)
        if snapshot is not None:
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO gold_publish (run_id, silver_version, silver_max_ts, versions)"
                    " VALUES (%s, %s, %s, %s) ON CONFLICT (run_id) DO UPDATE"
                    " SET published_at = now()",
                    (
                        snapshot.run_id,
                        snapshot.silver_version,
                        snapshot.silver_max_ts,
                        json.dumps(snapshot.versions),
                    ),
                )
        conn.commit()
    except BaseException:
        conn.rollback()
        raise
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
