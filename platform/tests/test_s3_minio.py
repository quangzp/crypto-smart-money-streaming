"""Đường ``s3://`` thật: raw zone (pyarrow.fs) + bronze (delta-rs) + batch ingest end-to-end
trên MinIO của ``docker-compose.dev.yml``. Skip khi không có MinIO (``MINIO_ENDPOINT`` hoặc
``localhost:9000``) — CI chạy phần còn lại của test bằng thư mục local."""

from __future__ import annotations

import os
import socket
import uuid

import pytest
from test_batch_ingest import START, FakeApi, _dataset, _keys, _raw

from smplatform.ingest.batch_ingest import BatchIngestWorker
from smplatform.ingest.bronze import read_bronze, storage_options_from_env, write_bronze
from smplatform.ingest.prices import PriceTable
from smplatform.ingest.ranges import InMemoryRangeStore
from smplatform.ingest.rawzone import RawZone


@pytest.fixture()
def minio(monkeypatch):
    """Endpoint kèm scheme (``http://localhost:9000``) — quy ước chung của delta-rs và Spark."""
    endpoint = os.environ.get("MINIO_ENDPOINT") or "http://localhost:9000"
    if "://" not in endpoint:
        endpoint = f"http://{endpoint}"
    host, _, port = endpoint.split("://", 1)[1].partition(":")
    try:
        socket.create_connection((host, int(port or 9000)), timeout=2).close()
    except OSError as exc:
        pytest.skip(f"MinIO không khả dụng ({endpoint}): {exc}")
    monkeypatch.setenv("MINIO_ENDPOINT", endpoint)
    monkeypatch.setenv("MINIO_ALLOW_HTTP", "true")
    return f"t-{uuid.uuid4().hex[:10]}"


def test_raw_zone_roundtrip_on_s3(minio) -> None:
    raw = RawZone(f"s3://raw/{minio}")
    response = {"schema_version": "v3", "transfers": [_raw(1, START)], "next_cursor": None}
    path = raw.save_page(response, 1000, 1009, 0)
    assert path.startswith("raw/")
    assert raw.read_page(path) == response
    raw.save_page(response, 1000, 1009, 0)  # ghi đè cùng đường dẫn
    assert raw.list_pages(1000, 1009) == [path]


def test_bronze_roundtrip_on_s3(minio) -> None:
    from smplatform.ingest.bronze import bronze_record
    from smplatform.ingest.gate import gate

    result = gate(_raw(1, START), PriceTable())
    uri = f"s3://bronze/{minio}"
    options = storage_options_from_env()
    assert write_bronze([bronze_record(result.transfer)], uri, storage_options=options) == 1
    rows = read_bronze(uri, storage_options=options)
    assert [r["tx_hash"] for r in rows] == [result.transfer.tx_hash]


def test_batch_ingest_end_to_end_on_s3(minio) -> None:
    raw = RawZone(f"s3://raw/{minio}")
    bronze_uri = f"s3://bronze/{minio}"
    worker = BatchIngestWorker(
        api=FakeApi(head=1009, rows=_dataset()),
        store=InMemoryRangeStore(start_block=START, range_blocks=4),
        prices=PriceTable(),
        raw_zone=raw,
        bronze_uri=bronze_uri,
        confirmations=2,
        owner="test",
        page_limit=3,
    )
    stats = worker.run_once()
    expected = {(r["tx_hash"], r["log_index"]) for r in _dataset() if r["block_number"] <= 1007}
    assert _keys(read_bronze(bronze_uri, storage_options=storage_options_from_env())) == expected
    total_files = sum(
        len(raw.list_pages(f, entry["to_block"])) for f, entry in worker.store.ranges.items()
    )
    assert total_files == stats.pages
