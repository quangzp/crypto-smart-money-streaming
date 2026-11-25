"""D2 chịu lỗi dữ liệu: hai bản cài luật alert (Real-time ``smplatform``, Batching ``smbatch``)
phải cho cùng tập ``(alert_id, severity)`` trên bộ dữ liệu chuẩn, hoặc lệch vì nguyên nhân đã biết.

Bộ dữ liệu chuẩn = kịch bản synthetic ①–④ (``config/synthetic_stream.jsonl``). Silver dựng bằng
đường kiểm tra của Batching; Real-time chạy ``enrich`` + ``alert_rows`` của ``smplatform`` trên
cùng silver đó (cùng ``value_usd``) ⇒ mọi lệch còn lại là do *luật*, không do dữ liệu vào.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest
from pyspark.sql import functions as F

from smbatch.gold.job import run_gold_batch
from smbatch.rules.quality import PRICES_SCHEMA, classify, parse_raw
from smbatch.silver.sink import write_batch
from smbatch.verify import parity
from smbatch.verify.cli import LakePaths, run_parity, shared_cex_addresses
from smbatch.verify.invariants import FAIL, PASS
from smbatch.verify.parity import AlertView

REPO_ROOT = Path(__file__).parents[2]
SEED_PATH = REPO_ROOT / "config" / "seed_addresses.yaml"
GOLD_CONFIG = REPO_ROOT / "config" / "gold.yaml"
SYNTHETIC_STREAM = REPO_ROOT / "config" / "synthetic_stream.jsonl"

CEX = "0xcex"


# --------------------------------------------------------------------------- phân loại (thuần)


def _view(severity="HIGH", value=2e6, to=CEX, rule="static_threshold") -> AlertView:
    return AlertView(severity, value, to, rule)


def test_classify_assigns_every_known_reason():
    batch = {
        "a:0": _view(),  # khớp
        "b:0": _view("CRITICAL", rule="adaptive_zscore"),  # z-score chỉ batch có
        "c:0": _view("CRITICAL", value=5.1e6),  # Real-time thấy giá 4.9M
        "d:0": _view(),  # Real-time chưa thấy giao dịch
        "e:0": _view(to="0xdeposit"),  # đích là ví deposit suy ra
        "f:0": _view(value=1.01e6),  # Real-time thấy 0.99M (dưới ngưỡng)
    }
    realtime = {
        "a:0": _view(),
        "b:0": _view(),
        "c:0": _view(value=4.9e6),
        "g:0": _view(),  # batch quarantine giao dịch này
    }
    realtime_seen = {"e:0": 2e6, "f:0": 0.99e6}
    report = parity.classify(realtime, batch, realtime_seen, {}, {CEX})
    assert report.matched == 1
    assert dict(report.diffs) == {
        (parity.SEVERITY, parity.ADAPTIVE_ZSCORE): 1,
        (parity.SEVERITY, parity.PRICE_SOURCE): 1,
        (parity.ONLY_BATCH, parity.REALTIME_NOT_SEEN): 1,
        (parity.ONLY_BATCH, parity.DEPOSIT_LABEL): 1,
        (parity.ONLY_BATCH, parity.PRICE_SOURCE): 1,
        (parity.ONLY_REALTIME, parity.BATCH_NOT_SEEN): 1,
    }
    assert parity.check_parity(report).status == PASS


def test_classify_flags_rule_drift_as_unexplained():
    # cùng giá, cùng nhãn mà khác severity / chỉ một bên alert ⇒ luật lệch
    batch = {"a:0": _view("CRITICAL", value=6e6), "b:0": _view()}
    realtime = {"a:0": _view("HIGH", value=6e6)}
    report = parity.classify(realtime, batch, {"b:0": 2e6}, {}, {CEX})
    assert dict(report.diffs) == {
        (parity.SEVERITY, parity.UNEXPLAINED): 1,
        (parity.ONLY_BATCH, parity.UNEXPLAINED): 1,
    }
    result = parity.check_parity(report)
    assert result.status == FAIL
    assert result.detail["samples"]["severity_diff/unexplained"] == ["a:0"]


# --------------------------------------------------------------------------- hai luồng trên Spark


def _platform():
    """``smplatform`` không cài trong môi trường batch ⇒ nạp từ mã nguồn (chỉ phần processing)."""
    src = str(REPO_ROOT / "platform" / "src")
    if src not in sys.path:
        sys.path.append(src)
    from smplatform.processing.common import gold, labels

    return gold, labels


@pytest.fixture(scope="module")
def lakes(spark, tmp_path_factory):
    """Silver chuẩn + gold Batching thật; trả về silver ở dạng cột của luồng Real-time."""
    rows = [json.loads(line) for line in SYNTHETIC_STREAM.read_text(encoding="utf-8").splitlines()]
    tmp = tmp_path_factory.mktemp("parity")
    paths = LakePaths(
        str(tmp / "bronze"), str(tmp / "silver"), str(tmp / "quarantine"), str(tmp / "gold")
    )
    raw = parse_raw(
        spark.createDataFrame(
            [(json.dumps(row, separators=(",", ":")),) for row in rows], "payload string"
        )
    )
    silver_df, quarantine_df = classify(raw, spark.createDataFrame([], PRICES_SCHEMA))
    write_batch(spark, silver_df, quarantine_df, paths.silver, paths.quarantine)
    run_gold_batch(spark, paths.silver, paths.gold, str(SEED_PATH), str(GOLD_CONFIG))

    # cột như ``smplatform.processing.common.schemas.parse_transfers`` sinh ra
    stream_silver = (
        spark.read.format("delta")
        .load(paths.silver)
        .select(
            "tx_hash",
            F.col("log_index").cast("int").alias("log_index"),
            "block_number",
            "block_time",
            "from_address",
            "to_address",
            "token_symbol",
            "value_usd",
            F.col("block_time").cast("timestamp").alias("ts"),
            F.col("amount").cast("double").alias("amount_d"),
        )
        .withColumn("date", F.to_date("ts"))
    )
    return {"paths": paths, "stream_silver": stream_silver, "tmp": tmp}


def _realtime_lake(lakes, name: str, with_deposits: bool, severity=None) -> str:
    """Chạy luật Real-time trên silver chuẩn, ghi ``<root>/gold/alerts`` + ``<root>/silver``."""
    gold, labels = _platform()
    spark = lakes["stream_silver"].sparkSession
    silver = lakes["stream_silver"]
    registry = labels.labels_df(spark)
    if with_deposits:  # như job ``wallets`` đã chạy: nhãn deposit suy ra có trong lake
        deposits = labels.infer_deposits(silver, registry)
        registry = registry.unionByName(deposits.select("address", "entity_name", "entity_type"))
    alerts = gold.alert_rows(labels.enrich(silver, registry))
    if severity is not None:
        alerts = alerts.withColumn("severity", severity)
    root = lakes["tmp"] / name
    alerts.write.format("delta").save(str(root / "gold" / "alerts"))
    silver.write.format("delta").save(str(root / "silver" / "transfers"))
    return str(root)


def test_realtime_and_batch_agree_on_golden_dataset(lakes):
    root = _realtime_lake(lakes, "rt_full", with_deposits=True)
    result = run_parity(lakes["paths"], root, shared_cex_addresses(SEED_PATH))
    assert result.status == PASS, result.detail
    # ① CRITICAL $5M, ③ chân quỹ → deposit, ④ chân $1.5M HIGH — cả hai luồng đều thấy
    assert result.detail["batch_total"] == result.detail["realtime_total"] == 3
    assert result.detail["matched"] == 3
    assert result.detail["diffs"] == {}


def test_missing_deposit_labels_is_an_explained_gap(lakes):
    # job ``wallets`` chưa chạy ⇒ Real-time chưa biết ví trung gian ③ là deposit ⇒ chỉ batch alert
    root = _realtime_lake(lakes, "rt_no_deposit", with_deposits=False)
    result = run_parity(lakes["paths"], root, shared_cex_addresses(SEED_PATH))
    assert result.status == PASS
    assert result.detail["diffs"] == {"only_batch/deposit_label": 1}


def test_old_realtime_critical_band_is_caught(lakes):
    # mốc CRITICAL cũ của Real-time ($10M, trước D2) ⇒ ① $5M ra HIGH ⇒ lệch không giải thích được
    old = F.when(F.col("value_usd") >= 10_000_000, "CRITICAL").otherwise("HIGH")
    root = _realtime_lake(lakes, "rt_old_band", with_deposits=True, severity=old)
    result = run_parity(lakes["paths"], root, shared_cex_addresses(SEED_PATH))
    assert result.status == FAIL
    assert result.detail["diffs"] == {"severity_diff/unexplained": 2}
