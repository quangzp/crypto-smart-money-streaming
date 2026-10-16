"""Silver suy ra từ bronze v2 (AD9, T3.0g) — chạy job thật trên Spark local.

AC: silver = bronze đã kiểm tra + dedup + gắn giá (đếm ``dedup_key`` duy nhất khớp); bản hỏng nằm
trong quarantine với lý do; xóa checkpoint + silver rồi chạy lại → silver dựng lại identical từ
bronze (không cần Kafka); bronze append thêm → chạy tiếp cùng checkpoint chỉ thêm row mới;
contract creation (to_address null) và bản trùng (dải ingest làm lại) đi đúng đường; thiếu giá →
quarantine ``missing_price`` và sửa bảng giá + dựng lại silver thì bản đó vào silver.
"""

from __future__ import annotations

import json
import shutil
from decimal import Decimal

import pytest
from deltalake import DeltaTable
from test_batch_ingest import START, _raw

from smplatform.batch.prices.job import build_price_rows, write_prices
from smplatform.batch.silver.job import run_stream_job
from smplatform.batch.silver.source import DELTA_FORMAT, StreamSourceConfig
from smplatform.ingest.bronze import BRONZE_V2_SCHEMA, bronze_rows_from_page, write_bronze
from smplatform.ingest.prices import PriceTable

DAY = "2024-09-25"  # ngày UTC của block_time trong _raw


def _bronze_rows(raws: list[dict], page: int = 0) -> list[dict]:
    """Raw Data API → dòng bronze v2, đúng như loader (không lọc gì)."""
    return bronze_rows_from_page(json.dumps({"transfers": raws}), START, START + 9, page)


def _append_bronze(uri: str, raws: list[dict], page: int = 0) -> None:
    write_bronze(_bronze_rows(raws, page), uri, schema=BRONZE_V2_SCHEMA)


def _key(row: dict) -> str:
    return f"{row['tx_hash']}:{row['log_index']}"


def _table(uri: str) -> list[dict]:
    return DeltaTable(uri).to_pyarrow_dataset().to_table().to_pylist()


def _run(spark, bronze: str, silver: str, checkpoint: str, quarantine: str, prices: str) -> None:
    run_stream_job(
        spark,
        StreamSourceConfig(DELTA_FORMAT, bronze, max_files_per_trigger=1),
        silver,
        checkpoint,
        quarantine,
        prices_uri=prices,
        available_now=True,
    )


@pytest.fixture()
def paths(tmp_path):
    p = {
        name: (tmp_path / name).as_posix()
        for name in ("bronze", "silver", "checkpoint", "quarantine", "prices")
    }
    write_prices(build_price_rows(PriceTable({"USDT": {DAY: 1.0}})), p["prices"])
    return p


def _seed_bronze(bronze: str) -> list[dict]:
    first = [_raw(1, START), _raw(2, START + 1), _raw(3, START + 2, to_address=None)]
    replay = [_raw(2, START + 1), _raw(4, START + 3)]  # dải làm lại: 2 bị trùng
    bad = [_raw(9, START + 4, amount_raw="not-a-number")]
    _append_bronze(bronze, first + bad, page=0)
    _append_bronze(bronze, replay, page=1)
    return first + replay


def test_silver_equals_bronze_checked_and_deduplicated(spark, paths) -> None:
    raws = _seed_bronze(paths["bronze"])
    _run(spark, **paths)
    silver = _table(paths["silver"])
    assert len(silver) == len({_key(r) for r in raws}) == 4
    assert {_key(r) for r in silver} == {_key(r) for r in raws}
    created = next(r for r in silver if r["tx_hash"] == "0x" + f"{3:064x}")
    assert created["to_address"] is None, "contract creation vẫn nằm trong silver"
    first = next(r for r in silver if r["tx_hash"] == "0x" + f"{1:064x}")
    assert first["amount"] == Decimal("2")  # _raw(1): 2_000_000 raw / 10^6
    assert (first["price_usd"], first["value_usd"]) == (1.0, 2.0), "giá gắn ở silver"
    quarantined = _table(paths["quarantine"])
    assert [r["reason"] for r in quarantined] == ["bad_amount_raw"], "bản hỏng không mất"
    assert json.loads(quarantined[0]["payload"])["amount_raw"] == "not-a-number"


def test_rebuild_from_bronze_is_identical(spark, paths) -> None:
    _seed_bronze(paths["bronze"])
    _run(spark, **paths)
    before = sorted(_table(paths["silver"]), key=_key)

    # dựng lại: xóa checkpoint + silver + quarantine, chạy lại — chỉ cần bronze + bảng giá
    shutil.rmtree(paths["checkpoint"])
    shutil.rmtree(paths["silver"])
    shutil.rmtree(paths["quarantine"])
    _run(spark, **paths)
    assert sorted(_table(paths["silver"]), key=_key) == before
    assert len(_table(paths["quarantine"])) == 1


def test_incremental_run_adds_only_new_rows(spark, paths) -> None:
    _seed_bronze(paths["bronze"])
    _run(spark, **paths)
    version_after_first = DeltaTable(paths["silver"]).version()

    _run(spark, **paths)  # không có bronze mới
    assert DeltaTable(paths["silver"]).version() == version_after_first, "không ghi thừa"

    _append_bronze(paths["bronze"], [_raw(5, START + 4), _raw(1, START)], page=2)  # 5 mới
    _run(spark, **paths)
    keys = {_key(r) for r in _table(paths["silver"])}
    assert len(keys) == 5 and "0x" + f"{5:064x}:0" in keys


def test_missing_price_is_quarantined_then_fixed_by_rebuild(spark, paths) -> None:
    eth = _raw(
        7, START, token_symbol="ETH", token_address=None, decimals=18, amount_raw=str(10**18)
    )
    _append_bronze(paths["bronze"], [_raw(1, START), eth])
    _run(spark, **paths)
    assert [_key(r) for r in _table(paths["silver"])] == [_key(_raw(1, START))]
    assert [r["reason"] for r in _table(paths["quarantine"])] == ["missing_price"]

    # sửa giá: bổ sung giá ETH rồi dựng lại silver từ bronze
    fixed = PriceTable({"USDT": {DAY: 1.0}, "ETH": {DAY: 2500.0}})
    write_prices(build_price_rows(fixed), paths["prices"])
    for name in ("checkpoint", "silver", "quarantine"):
        shutil.rmtree(paths[name])
    _run(spark, **paths)
    by_key = {_key(r): r for r in _table(paths["silver"])}
    assert len(by_key) == 2
    assert by_key[_key(eth)]["value_usd"] == 2500.0
