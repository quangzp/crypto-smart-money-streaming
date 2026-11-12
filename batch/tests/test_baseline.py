"""Baseline z-score (T3.3b): median/MAD per entity × giờ, công thức z, ca null, severity.

Spark local, dữ liệu dựng tay để biết trước đáp án đúng từng con số (không phụ thuộc simulator).
"""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import pytest
from deltalake import DeltaTable

from smplatform.batch.baseline.job import compute_baseline, refresh_baseline
from smplatform.rules.baseline import apply_z_score
from smplatform.rules.quality import SILVER_SCHEMA
from smplatform.rules.schema import G_BASELINE_SCHEMA, Label, load_config
from smplatform.rules.transform import build_alerts, enrich

CONFIG = load_config(Path(__file__).parents[2] / "config" / "gold.yaml")
DAY = 86_400
BASE_DAY = 20_000 * DAY  # đầu một ngày UTC
HOT_WALLET = "0x" + "bb" * 20


def _label(address: str, name: str, entity_type: str) -> Label:
    return Label(address, name, entity_type, name, "test", name, 1)


def _fund(index: int) -> str:
    return "0x" + f"{index:040x}"


LABELS = [
    _label(_fund(1), "Jump Trading", "FUND_MM"),
    _label(_fund(2), "Wintermute", "FUND_MM"),
    _label(_fund(3), "Flat Fund", "FUND_MM"),
    _label(HOT_WALLET, "Binance", "CEX"),
]


def _transfer(seq: int, fund: int, day: int, hour: int, value: float, to: str = HOT_WALLET) -> dict:
    return {
        "tx_hash": "0x" + f"{seq:064x}",
        "from_address": _fund(fund),
        "to_address": to,
        "block_time": BASE_DAY + day * DAY + hour * 3600 + 17,
        "value_usd": value,
    }


def _silver(spark, rows: list[dict]):
    records = []
    for row in rows:
        values = {
            "dedup_key": f"{row['tx_hash']}:0",
            "schema_version": "v1",
            "tx_hash": row["tx_hash"],
            "log_index": 0,
            "block_number": 1,
            "block_time": row["block_time"],
            "from_address": row["from_address"],
            "to_address": row["to_address"],
            "token_symbol": "USDT",
            "token_address": "0xdac17f958d2ee523a2206206994597c13d831ec7",
            "amount": Decimal(str(row["value_usd"])),
            "amount_raw": "1",
            "price_usd": 1.0,
            "value_usd": float(row["value_usd"]),
            "source": "rpc",
            "date": "2000-01-01",
        }
        records.append(tuple(values[f.name] for f in SILVER_SCHEMA.fields))
    return spark.createDataFrame(records, SILVER_SCHEMA)


def _history_rows() -> list[dict]:
    """Lịch sử đủ để tính baseline (ngày tính từ ``BASE_DAY``, cửa sổ 60 ngày kết thúc ở ngày 109).

    - Jump, giờ 10: ngày 100–109, tổng giờ 100k..1M (tách 2 giao dịch) ⇒ median 550k, MAD 250k.
    - Jump, giờ 11: chỉ 2 ngày ⇒ chưa đủ mẫu. Jump, ngày 0: ngoài cửa sổ 60 ngày.
    - Wintermute, giờ 10: 3 ngày ⇒ chưa đủ mẫu. Flat Fund: 8 ngày y hệt ⇒ MAD = 0.
    - Jump chuyển cho ví không nhãn: không thuộc dân số FUND_MM → CEX.
    """
    rows: list[dict] = []

    def add(fund: int, day: int, hour: int, value: float, to: str = HOT_WALLET) -> None:
        rows.append(_transfer(len(rows) + 1, fund, day, hour, value, to))

    for day in range(10):
        total = (day + 1) * 100_000.0
        add(1, 100 + day, 10, total / 2)
        add(1, 100 + day, 10, total / 2)
    for day in (100, 101):
        add(1, day, 11, 400_000.0)
    add(1, 0, 10, 9_000_000_000.0)
    for day in range(3):
        add(2, 100 + day, 10, 700_000.0)
    for day in range(8):
        add(3, 100 + day, 10, 300_000.0)
    add(1, 105, 10, 5_000_000.0, to="0x" + "cc" * 20)
    return rows


@pytest.fixture(scope="module")
def baseline_rows(spark):
    silver = _silver(spark, _history_rows())
    enriched = enrich(silver, LABELS)
    table = compute_baseline(enriched, CONFIG)
    assert [f.name for f in table.schema.fields] == [f.name for f in G_BASELINE_SCHEMA.fields]
    return {(r["entity_key"], r["hour_of_day"]): r.asDict() for r in table.collect()}


def test_median_and_mad_are_exact_and_window_limited(baseline_rows) -> None:
    jump = baseline_rows[("Jump Trading", 10)]
    assert (jump["median_usd"], jump["mad_usd"], jump["sample_days"]) == (550_000.0, 250_000.0, 10)
    assert jump["window_days"] == CONFIG.baseline_window_days
    last = BASE_DAY + 109 * DAY + 10 * 3600 + 17  # block_time lớn nhất trong dữ liệu
    assert jump["computed_through_ts"] == max(r["block_time"] for r in _history_rows()) == last


def test_population_only_counts_fund_to_cex(baseline_rows) -> None:
    assert baseline_rows[("Jump Trading", 11)]["sample_days"] == 2
    assert {key[0] for key in baseline_rows} == {"Jump Trading", "Wintermute", "Flat Fund"}
    assert baseline_rows[("Jump Trading", 10)]["sample_days"] == 10, (
        "ví không nhãn/ngoài cửa sổ bị loại"
    )


def _z(spark, baseline_table, rows: list[tuple[str, int, float]]):
    df = spark.createDataFrame(
        [(entity, BASE_DAY + 150 * DAY + hour * 3600, value) for entity, hour, value in rows],
        "from_entity_key string, block_time long, value_usd double",
    )
    return [r["z_score"] for r in apply_z_score(df, baseline_table, CONFIG).collect()]


def test_z_score_formula_and_null_cases(spark, baseline_rows) -> None:
    table = spark.createDataFrame(
        [tuple(row[c] for c in G_BASELINE_SCHEMA.fieldNames()) for row in baseline_rows.values()],
        G_BASELINE_SCHEMA,
    )
    z = _z(
        spark,
        table,
        [
            ("Jump Trading", 10, 2_000_000.0),  # đủ mẫu
            ("Jump Trading", 11, 2_000_000.0),  # 2 ngày < min_sample_days
            ("Wintermute", 10, 2_000_000.0),  # 3 ngày < min_sample_days
            ("Flat Fund", 10, 2_000_000.0),  # MAD = 0 ⇒ không đo được
            ("Unknown Fund", 10, 2_000_000.0),  # không có baseline
            ("Jump Trading", 3, 2_000_000.0),  # giờ không có baseline
        ],
    )
    expected = (2_000_000.0 - 550_000.0) / (1.4826 * 250_000.0)
    assert z[0] == pytest.approx(expected) and expected > CONFIG.z_critical
    assert z[1:] == [None] * 5
    assert _z(spark, None, [("Jump Trading", 10, 2_000_000.0)]) == [None], "không có bảng baseline"


def test_zscore_promotes_severity_below_absolute_band(spark, baseline_rows) -> None:
    table = spark.createDataFrame(
        [tuple(row[c] for c in G_BASELINE_SCHEMA.fieldNames()) for row in baseline_rows.values()],
        G_BASELINE_SCHEMA,
    )
    candidates = [  # cả hai dưới 5M ⇒ băng tuyệt đối chỉ cho HIGH
        _transfer(900, 1, 150, 10, 2_000_000.0),  # z ≈ 3.9 ≥ 3
        _transfer(901, 1, 150, 10, 1_000_000.0),  # z ≈ 1.2
    ]
    alerts, _ = build_alerts(enrich(_silver(spark, candidates), LABELS), CONFIG, table)
    by_id = {r["tx_hash"]: r for r in alerts.collect()}
    big, small = by_id["0x" + f"{900:064x}"], by_id["0x" + f"{901:064x}"]
    assert (big["severity"], big["detection_rule"]) == ("CRITICAL", "adaptive_zscore")
    assert (small["severity"], small["detection_rule"]) == ("HIGH", "static_threshold")
    assert big["z_score"] > CONFIG.z_critical > small["z_score"] > 0
    without, _ = build_alerts(enrich(_silver(spark, candidates), LABELS), CONFIG)
    assert {r["severity"] for r in without.collect()} == {"HIGH"}
    assert {r["z_score"] for r in without.collect()} == {None}


def test_refresh_writes_only_when_content_changes(spark, tmp_path) -> None:
    gold = str(tmp_path / "gold")
    rows = _history_rows()
    enriched = enrich(_silver(spark, rows), LABELS)
    _, first = refresh_baseline(spark, enriched, gold, CONFIG)
    version = DeltaTable(f"{gold}/baseline").version()
    _, again = refresh_baseline(spark, enriched, gold, CONFIG)
    assert (first["baseline_written"], again["baseline_written"]) == (1, 0)
    assert DeltaTable(f"{gold}/baseline").version() == version, "không đổi ⇒ không có version mới"
    assert first["baseline_cells"] == 4 and first["baseline_measurable"] == 1

    more = rows + [_transfer(950, 1, 113, 10, 123_000.0)]  # thêm ngày ⇒ baseline đổi
    _, changed = refresh_baseline(spark, enrich(_silver(spark, more), LABELS), gold, CONFIG)
    assert changed["baseline_written"] == 1
    assert DeltaTable(f"{gold}/baseline").version() == version + 1
