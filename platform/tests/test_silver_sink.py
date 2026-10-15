"""Sink test: write_batch idempotent theo MERGE dedup_key (T2.3, AD2)."""

from __future__ import annotations

from pathlib import Path

from deltalake import DeltaTable

from smplatform.batch.silver.schema import classify, parse_json
from smplatform.batch.silver.sink import write_batch

FIXTURES = Path(__file__).parent / "fixtures" / "transfer_v1"


def _payload_df(spark, payloads: list[str]):
    return spark.createDataFrame([(p,) for p in payloads], "payload string")


def _run_batch(spark, raws: list[str], silver_uri: str, quarantine_uri: str) -> None:
    valid, invalid = classify(parse_json(_payload_df(spark, raws)))
    write_batch(spark, valid, invalid, silver_uri, quarantine_uri)


def test_write_batch_creates_silver_and_quarantine(spark, tmp_path):
    raws = [
        (FIXTURES / "valid" / name).read_text(encoding="utf-8")
        for name in ("usdt_cex_dump.json", "eth_native_transfer.json")
    ]
    raws.append((FIXTURES / "invalid" / "zero_amount.json").read_text(encoding="utf-8"))
    silver_uri = str(tmp_path / "silver")
    quarantine_uri = str(tmp_path / "quarantine")
    _run_batch(spark, raws, silver_uri, quarantine_uri)

    rows = DeltaTable(silver_uri).to_pyarrow_dataset().to_table().to_pylist()
    assert {r["dedup_key"] for r in rows} == {
        "0x9e1a8c8f9c9f1f5f3f0c5d2b7e6a4d8c1b2a3d4e5f60718293a4b5c6d7e8f90a:3",
        "0x3f0c5d2b7e6a4d8c1b2a3d4e5f60718293a4b5c6d7e8f90a9e1a8c8f9c9f1f5f:0",
    }
    quarantined = DeltaTable(quarantine_uri).to_pyarrow_table().to_pylist()
    assert len(quarantined) == 1
    assert quarantined[0]["reason"] == "amount_must_be_positive"


def test_write_batch_replay_is_idempotent(spark, tmp_path):
    """Batch bị replay sau crash (checkpoint chưa commit) → không sinh row trùng."""
    raws = [
        (FIXTURES / "valid" / "usdt_cex_dump.json").read_text(encoding="utf-8"),
        # nhân bản trong batch: sink phải tự dropDuplicates trước MERGE
        (FIXTURES / "valid" / "usdt_cex_dump.json").read_text(encoding="utf-8"),
        (FIXTURES / "valid" / "wbtc_transfer.json").read_text(encoding="utf-8"),
    ]
    raws.append((FIXTURES / "invalid" / "bad_source.json").read_text(encoding="utf-8"))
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
    batch1 = [(FIXTURES / "valid" / "usdt_cex_dump.json").read_text(encoding="utf-8")]
    batch2 = [
        (FIXTURES / "valid" / "wbtc_transfer.json").read_text(encoding="utf-8"),
        # replay event cũ ở batch sau → phải bị MERGE bỏ qua
        (FIXTURES / "valid" / "usdt_cex_dump.json").read_text(encoding="utf-8"),
    ]
    _run_batch(spark, batch1, silver_uri, quarantine_uri)
    _run_batch(spark, batch2, silver_uri, quarantine_uri)
    rows = DeltaTable(silver_uri).to_pyarrow_dataset().to_table().to_pylist()
    assert {r["dedup_key"] for r in rows} == {
        "0x9e1a8c8f9c9f1f5f3f0c5d2b7e6a4d8c1b2a3d4e5f60718293a4b5c6d7e8f90a:3",
        "0x5f60718293a4b5c6d7e8f90a9e1a8c8f9c9f1f5f3f0c5d2b7e6a4d8c1b2a3d4e:5",
    }
