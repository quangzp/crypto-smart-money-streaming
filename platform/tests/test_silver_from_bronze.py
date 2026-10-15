"""Silver suy ra từ bronze (AD9, T3.0d phần b) — chạy job thật trên Spark local.

AC: silver = bronze đã dedup (đếm ``dedup_key`` duy nhất khớp); xóa checkpoint + silver rồi
chạy lại → silver dựng lại identical từ bronze (không cần Kafka); bronze append thêm →
chạy tiếp cùng checkpoint chỉ thêm row mới; contract creation (to_address null) và bản
trùng (bronze có thể trùng do batch ingest làm lại dải) đều đi đúng đường.
"""

from __future__ import annotations

import shutil
from decimal import Decimal
from pathlib import Path

import pytest
from deltalake import DeltaTable
from test_batch_ingest import START, _raw

from smplatform.batch.silver.job import run_stream_job
from smplatform.batch.silver.source import DELTA_FORMAT, StreamSourceConfig
from smplatform.ingest.bronze import bronze_record, write_bronze
from smplatform.ingest.gate import gate
from smplatform.ingest.prices import PriceTable


def _bronze_rows(raws: list[dict]) -> list[dict]:
    """Raw Data API → dòng bronze, đúng như batch ingest (kể cả contract creation)."""
    rows = []
    for raw in raws:
        result = gate(raw, PriceTable())
        assert result.accepted or result.reason == "contract_creation", result.reason
        if result.transfer is not None:
            rows.append(bronze_record(result.transfer))
        else:
            from smplatform.contracts.transfer import Transfer

            rows.append(bronze_record(Transfer.model_validate_json(result.raw_json)))
    return rows


def _key(row: dict) -> str:
    return f"{row['tx_hash']}:{row['log_index']}"


def _silver(uri: str) -> list[dict]:
    return DeltaTable(uri).to_pyarrow_dataset().to_table().to_pylist()


def _run(spark, bronze: str, silver: str, checkpoint: str, quarantine: str) -> None:
    run_stream_job(
        spark,
        StreamSourceConfig(DELTA_FORMAT, bronze, max_files_per_trigger=1),
        silver,
        checkpoint,
        quarantine,
        available_now=True,
    )


@pytest.fixture()
def paths(tmp_path):
    return {
        "bronze": (tmp_path / "bronze").as_posix(),
        "silver": (tmp_path / "silver").as_posix(),
        "checkpoint": (tmp_path / "checkpoint").as_posix(),
        "quarantine": (tmp_path / "quarantine").as_posix(),
    }


def _seed_bronze(bronze: str) -> list[dict]:
    first = _bronze_rows(
        [_raw(1, START), _raw(2, START + 1), _raw(3, START + 2, to_address=None)]  # + creation
    )
    replay = _bronze_rows([_raw(2, START + 1), _raw(4, START + 3)])  # dải làm lại: 2 bị trùng
    write_bronze(first, bronze)
    write_bronze(replay, bronze)
    return first + replay


def test_silver_equals_bronze_deduplicated(spark, paths) -> None:
    bronze_rows = _seed_bronze(paths["bronze"])
    _run(spark, **paths)
    silver = _silver(paths["silver"])
    assert len(silver) == len({_key(r) for r in bronze_rows}) == 4
    assert {_key(r) for r in silver} == {_key(r) for r in bronze_rows}
    by_key = {_key(r): r for r in silver}
    created = next(r for r in silver if r["tx_hash"] == "0x" + f"{3:064x}")
    assert created["to_address"] is None, "contract creation vẫn nằm trong silver"
    assert by_key[_key(bronze_rows[0])]["amount"] == Decimal("2")  # _raw(1): 2_000_000 raw / 10^6
    assert not Path(paths["quarantine"]).exists(), "bronze đã qua gate ⇒ không có bản hỏng"


def test_rebuild_from_bronze_is_identical(spark, paths) -> None:
    _seed_bronze(paths["bronze"])
    _run(spark, **paths)
    before = sorted(_silver(paths["silver"]), key=_key)

    # dựng lại: xóa checkpoint + silver, chạy lại — chỉ cần bronze
    shutil.rmtree(paths["checkpoint"])
    shutil.rmtree(paths["silver"])
    _run(spark, **paths)
    after = sorted(_silver(paths["silver"]), key=_key)
    assert after == before


def test_incremental_run_adds_only_new_rows(spark, paths) -> None:
    _seed_bronze(paths["bronze"])
    _run(spark, **paths)
    version_after_first = DeltaTable(paths["silver"]).version()

    _run(spark, **paths)  # không có bronze mới
    assert DeltaTable(paths["silver"]).version() == version_after_first, "không ghi thừa"

    write_bronze(_bronze_rows([_raw(5, START + 4), _raw(1, START)]), paths["bronze"])  # 5 mới
    _run(spark, **paths)
    keys = {_key(r) for r in _silver(paths["silver"])}
    assert len(keys) == 5 and "0x" + f"{5:064x}:0" in keys
