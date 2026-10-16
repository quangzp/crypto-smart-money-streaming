"""Sink test: write_batch idempotent theo MERGE dedup_key (T2.3, AD2) trên bản ghi gốc Data API."""

from __future__ import annotations

import json
from pathlib import Path

from deltalake import DeltaTable

from smplatform.batch.silver.sink import write_batch
from smplatform.rules.quality import PRICES_SCHEMA, classify, parse_raw

FIXTURES = Path(__file__).parent / "fixtures" / "transfer_raw"
USDT_KEY = "0x9e1a8c8f9c9f1f5f3f0c5d2b7e6a4d8c1b2a3d4e5f60718293a4b5c6d7e8f90a:3"
ETH_KEY = "0x3f0c5d2b7e6a4d8c1b2a3d4e5f60718293a4b5c6d7e8f90a9e1a8c8f9c9f1f5f:0"
WBTC_KEY = "0x5f60718293a4b5c6d7e8f90a9e1a8c8f9c9f1f5f3f0c5d2b7e6a4d8c1b2a3d4e:5"


def _fixture(kind: str, name: str) -> str:
    return (FIXTURES / kind / name).read_text(encoding="utf-8")


def _run_batch(spark, raws: list[str], silver_uri: str, quarantine_uri: str) -> None:
    prices = spark.createDataFrame(
        [("ETH", "2024-09-25", 2600.0), ("WBTC", "2024-09-25", 64_000.0)], PRICES_SCHEMA
    )
    payloads = spark.createDataFrame([(p,) for p in raws], "payload string")
    valid, invalid = classify(parse_raw(payloads), prices)
    write_batch(spark, valid, invalid, silver_uri, quarantine_uri)


def test_write_batch_creates_silver_and_quarantine(spark, tmp_path):
    raws = [_fixture("valid", n) for n in ("usdt_cex_dump.json", "eth_native_transfer.json")]
    raws.append(_fixture("invalid", "zero_amount.json"))
    silver_uri = str(tmp_path / "silver")
    quarantine_uri = str(tmp_path / "quarantine")
    _run_batch(spark, raws, silver_uri, quarantine_uri)

    rows = DeltaTable(silver_uri).to_pyarrow_dataset().to_table().to_pylist()
    assert {r["dedup_key"] for r in rows} == {USDT_KEY, ETH_KEY}
    assert all(r["value_usd"] > 0 for r in rows), "giá gắn ở silver"
    quarantined = DeltaTable(quarantine_uri).to_pyarrow_table().to_pylist()
    assert len(quarantined) == 1
    assert quarantined[0]["reason"] == "amount_must_be_positive"


def test_write_batch_replay_is_idempotent(spark, tmp_path):
    """Batch bị replay sau crash (checkpoint chưa commit) → không sinh row trùng."""
    raws = [
        _fixture("valid", "usdt_cex_dump.json"),
        # nhân bản trong batch: sink phải tự dropDuplicates trước MERGE
        _fixture("valid", "usdt_cex_dump.json"),
        _fixture("valid", "wbtc_transfer.json"),
        _fixture("invalid", "uppercase_tx_hash.json"),
    ]
    silver_uri = str(tmp_path / "silver")
    quarantine_uri = str(tmp_path / "quarantine")
    _run_batch(spark, raws, silver_uri, quarantine_uri)
    _run_batch(spark, raws, silver_uri, quarantine_uri)  # replay
    _run_batch(spark, raws, silver_uri, quarantine_uri)  # replay lần nữa

    rows = DeltaTable(silver_uri).to_pyarrow_dataset().to_table().to_pylist()
    assert len(rows) == 2
    quarantined = DeltaTable(quarantine_uri).to_pyarrow_table().to_pylist()
    assert len(quarantined) == 1


def test_write_batch_appends_new_events_only(spark, tmp_path):
    silver_uri = str(tmp_path / "silver")
    quarantine_uri = str(tmp_path / "quarantine")
    batch1 = [_fixture("valid", "usdt_cex_dump.json")]
    batch2 = [
        _fixture("valid", "wbtc_transfer.json"),
        # replay event cũ ở batch sau → phải bị MERGE bỏ qua
        _fixture("valid", "usdt_cex_dump.json"),
    ]
    _run_batch(spark, batch1, silver_uri, quarantine_uri)
    _run_batch(spark, batch2, silver_uri, quarantine_uri)
    rows = DeltaTable(silver_uri).to_pyarrow_dataset().to_table().to_pylist()
    assert {r["dedup_key"] for r in rows} == {USDT_KEY, WBTC_KEY}
    assert json.loads(_fixture("valid", "wbtc_transfer.json"))["token_symbol"] == "WBTC"
