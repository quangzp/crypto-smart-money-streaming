"""T2.4 AC: gold có dữ liệu sau khi replay synthetic + khớp ground truth.

Nguồn đáp án DUY NHẤT: ``config/synthetic_stream.jsonl`` (16 transfer) +
``config/expected_outputs.json`` (tag từng transfer, cửa sổ netflow) do
``simulator.seeding.cli`` sinh — test đọc trực tiếp 2 file (không import module
simulator: CI platform không cài simulator). USDT 1:1 USD nên đáp án không phụ thuộc
giá:

- ① dump_direct $5M FUND_MM→CEX        → g_alerts CRITICAL (AD8-2: ≥ $5M)
- ② internal_transfer $5M same-entity  → KHÔNG alert, suppressed same_entity +1
- ③ dump_via_intermediary              → ví trung gian X (không nhãn) có lịch sử chuyển tiếp
  vào Binance ≥ N lần ⇒ registry v2 gán X = deposit Binance (T3.3a) ⇒ chân FUND_MM → X = ALERT
  CRITICAL; chân X → hot wallet không alert
- ④ mixed_flow                         → g_netflow khớp netflow_windows trong JSON
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from deltalake import DeltaTable

from smbatch.gold.job import run_gold_batch
from smbatch.rules.quality import PRICES_SCHEMA, classify, parse_raw
from smbatch.rules.schema import load_config, load_registry
from smbatch.silver.sink import write_batch

REPO_ROOT = Path(__file__).parents[2]
SEED_PATH = REPO_ROOT / "config" / "seed_addresses.yaml"
GOLD_CONFIG = REPO_ROOT / "config" / "gold.yaml"
EXPECTED_OUTPUTS = REPO_ROOT / "config" / "expected_outputs.json"
SYNTHETIC_STREAM = REPO_ROOT / "config" / "synthetic_stream.jsonl"


def _key(row: dict) -> str:
    return f"{row['tx_hash']}:{row['log_index']}"


@pytest.fixture(scope="module")
def gold_env(spark, tmp_path_factory):
    """Seed silver bằng đường kiểm tra + giá (parse_raw → classify → write_batch), chạy gold."""
    rows = [json.loads(line) for line in SYNTHETIC_STREAM.read_text(encoding="utf-8").splitlines()]
    expected = json.loads(EXPECTED_OUTPUTS.read_text(encoding="utf-8"))
    by_key = {_key(row): row for row in rows}
    # (scenario_id, thứ tự trong kịch bản) → transfer
    scenario_rows = {
        (scenario["scenario_id"], index): by_key[_key(tagged)]
        for scenario in expected["scenarios"]
        for index, tagged in enumerate(scenario["transfers"])
    }
    # (scenario_id, expectation) → các transfer mang tag đó
    tagged: dict[tuple[str, str], list[dict]] = {}
    for scenario in expected["scenarios"]:
        for tag in scenario["transfers"]:
            key = (scenario["scenario_id"], tag["expectation"])
            tagged.setdefault(key, []).append(by_key[_key(tag)])
    tmp = tmp_path_factory.mktemp("gold")
    silver_uri = str(tmp / "silver")
    batch_df = parse_raw(
        spark.createDataFrame(
            [(json.dumps(row, separators=(",", ":")),) for row in rows], "payload string"
        )
    )
    # kịch bản synthetic chỉ dùng USDT ⇒ stablecoin = 1.0, không cần dòng trong bảng giá
    silver_df, quarantine_df = classify(batch_df, spark.createDataFrame([], PRICES_SCHEMA))
    write_batch(spark, silver_df, quarantine_df, silver_uri, str(tmp / "quarantine"))

    gold_uri = str(tmp / "gold")
    stats = run_gold_batch(
        spark,
        silver_uri,
        gold_uri,
        registry_path=str(SEED_PATH),
        config_path=str(GOLD_CONFIG),
    )
    labels = {label.address: label for label in load_registry(SEED_PATH)}
    dump = scenario_rows[("dump_direct", 0)]
    return {
        "fund": labels[dump["from_address"]],
        "cex": labels[dump["to_address"]],
        "gold_uri": gold_uri,
        "stats": stats,
        "scenario_rows": scenario_rows,
        "tagged": tagged,
        "expected": expected,
    }


def _rows(uri: str) -> list[dict]:
    return DeltaTable(uri).to_pyarrow_dataset().to_table().to_pylist()


def test_alerts_match_ground_truth(gold_env):
    alerts = _rows(str(Path(gold_env["gold_uri"]) / "alerts"))
    by_id = {r["alert_id"]: r for r in alerts}
    rows = gold_env["scenario_rows"]
    tagged = gold_env["tagged"]
    # mọi transfer tag ALERT (① + ③ chân quỹ → deposit) + chân $1.5M FUND_MM → CEX của ④;
    # ② nội bộ, ③ chân X → hot wallet và lịch sử deposit đều không alert
    expected_ids = {
        _key(row)
        for (_, expectation), group in tagged.items()
        if expectation == "ALERT"
        for row in group
    } | {_key(rows[("mixed_flow", 3)])}
    assert set(by_id) == expected_ids
    dump = by_id[_key(rows[("dump_direct", 0)])]
    assert dump["severity"] == "CRITICAL"  # AD8-2: value ≥ $5M
    assert dump["detection_rule"] == "static_threshold"
    assert dump["from_entity_key"] == gold_env["fund"].entity_key
    assert dump["to_entity_key"] == gold_env["cex"].entity_key
    assert dump["from_entity_type"] == "FUND_MM"
    assert dump["to_entity_type"] == "CEX"
    assert dump["signal_state"] == "final"
    assert dump["threshold_usd"] == 1_000_000.0

    via = by_id[_key(tagged[("dump_via_intermediary", "ALERT")][0])]
    assert via["severity"] == "CRITICAL"
    assert via["from_entity_type"] == "FUND_MM"
    assert (via["to_entity_type"], via["to_entity_key"]) == ("CEX", gold_env["cex"].entity_key)
    assert via["to_entity_name"] == f"{gold_env['cex'].entity_key} deposit"

    partial = by_id[_key(rows[("mixed_flow", 3)])]
    assert partial["severity"] == "HIGH"  # $1.5M: qua rule nhưng dưới mốc CRITICAL


def test_suppressed_only_metric_no_table(gold_env):
    stats = gold_env["stats"]
    assert stats["suppressed_same_entity"] == 1  # ② Jump→Jump (đích cùng entity)
    # ③ chân quỹ → X giờ là FUND_MM → CEX (deposit) nên không còn bị loại "không phải sàn"
    assert stats["suppressed_not_cex_destination"] == 0
    assert stats["registry_deposit"] >= 1  # X được gán deposit Binance
    gold_dir = Path(gold_env["gold_uri"])
    assert not (gold_dir / "suppressed").exists()  # AD8(3): không có bảng


def test_netflow_matches_expected_outputs(gold_env):
    expected = gold_env["expected"]
    mixed = next(s for s in expected["scenarios"] if s["scenario_id"] == "mixed_flow")
    windows = mixed["netflow_windows"]
    fund_key = gold_env["fund"].entity_key
    step = load_config(GOLD_CONFIG).step_seconds
    rows = {
        r["window_start_ts"]: r
        for r in _rows(str(Path(gold_env["gold_uri"]) / "netflow"))
        if r["entity_key"] == fund_key
    }
    for window in windows:
        # JSON tính cửa sổ từ block_time sự kiện đầu ④; gold trượt trên lưới ``step``
        # ⇒ cửa sổ gold chứa đúng các sự kiện đó bắt đầu ở mốc lưới ngay dưới
        start = window["from_block_time"] - window["from_block_time"] % step
        row = rows[start]
        assert row["inflow_usd"] == pytest.approx(window["inflow_usd"]), window
        assert row["outflow_usd"] == pytest.approx(window["outflow_usd"]), window
        assert row["netflow_usd"] == pytest.approx(window["netflow_usd"]), window
        assert row["window_minutes"] == 10


def test_netflow_by_token_consistent_with_total(gold_env):
    gold_dir = Path(gold_env["gold_uri"])
    total = {(r["entity_key"], r["window_start_ts"]): r for r in _rows(str(gold_dir / "netflow"))}
    by_token = _rows(str(gold_dir / "netflow_by_token"))
    assert by_token, "by_token phải có dữ liệu"
    for row in by_token:
        key = (row["entity_key"], row["window_start_ts"])
        assert row["token_symbol"] == "USDT"
        assert row["netflow_usd"] == pytest.approx(total[key]["netflow_usd"])


def test_gold_batch_recompute_is_idempotent(spark, gold_env, tmp_path):
    gold_uri = gold_env["gold_uri"]
    before = {
        name: _rows(str(Path(gold_uri) / name))
        for name in ("alerts", "netflow", "netflow_by_token")
    }
    run_gold_batch(
        spark,
        str(Path(gold_uri).parent / "silver"),
        gold_uri,
        registry_path=str(SEED_PATH),
        config_path=str(GOLD_CONFIG),
    )
    after = {
        name: _rows(str(Path(gold_uri) / name))
        for name in ("alerts", "netflow", "netflow_by_token")
    }
    for name in before:
        assert _sorted(before[name]) == _sorted(after[name]), name


def _sorted(rows: list[dict]) -> list[dict]:
    return sorted(rows, key=lambda r: json.dumps(r, sort_keys=True, default=str))


def test_gold_publishes_final_to_postgres(gold_env, pg):
    """Gold thật (Spark) → Postgres: ``final`` khớp bảng Delta; publish lại không đổi."""
    from smbatch.gold.publish import publish_gold

    gold_uri = gold_env["gold_uri"]
    sent = publish_gold(pg, gold_uri)
    for name in ("alerts", "netflow", "netflow_by_token"):
        assert sent[name] == len(_rows(str(Path(gold_uri) / name))), name
    with pg.cursor() as cur:
        cur.execute("SELECT alert_id, severity, signal_state FROM alerts ORDER BY severity")
        alerts = cur.fetchall()
        assert [(a["severity"], a["signal_state"]) for a in alerts] == [
            ("CRITICAL", "final"),
            ("CRITICAL", "final"),
            ("HIGH", "final"),
        ]
        cur.execute("SELECT alert_id, updated_at FROM alerts ORDER BY alert_id")
        before = cur.fetchall()
    publish_gold(pg, gold_uri)
    with pg.cursor() as cur:
        cur.execute("SELECT alert_id, updated_at FROM alerts ORDER BY alert_id")
        assert cur.fetchall() == before


def test_gold_writes_manifest_after_all_tables(gold_env):
    """D5: một dòng manifest = snapshot nhất quán (version silver + version từng bảng gold)."""
    from smbatch.gold import manifest

    gold_uri = gold_env["gold_uri"]
    snapshot = manifest.read_latest(gold_uri)
    assert snapshot is not None
    assert snapshot.silver_version == 0  # silver chỉ ghi một lần trong fixture
    for name in manifest.GOLD_TABLES:
        assert snapshot.versions[name] == DeltaTable(str(Path(gold_uri) / name)).version(), name
    rows = [json.loads(line) for line in SYNTHETIC_STREAM.read_text(encoding="utf-8").splitlines()]
    times = [r["block_time"] for r in rows]
    assert (snapshot.silver_min_ts, snapshot.silver_max_ts) == (min(times), max(times))


def test_publish_reads_snapshot_and_is_atomic(gold_env, pg, tmp_path, monkeypatch):
    """D5: publish đọc bảng AS OF manifest (gold chạy dở không lọt ra) và một transaction."""
    import shutil

    import pyarrow as pa
    from deltalake import write_deltalake

    from smbatch.gold import publish

    gold_uri = str(tmp_path / "gold")
    shutil.copytree(gold_env["gold_uri"], gold_uri)
    alerts_uri = str(Path(gold_uri) / "alerts")
    current = DeltaTable(alerts_uri).to_pyarrow_dataset().to_table()
    half_done = current.slice(0, 1).set_column(
        current.schema.get_field_index("alert_id"), "alert_id", pa.array(["0xhalfdone:0"])
    )
    write_deltalake(alerts_uri, half_done, mode="append")  # gold lượt sau đang ghi dở

    calls = []
    real = publish.upsert_rows

    def flaky(conn, table, rows, **kw):
        calls.append(table.name)
        if table.name == "netflow":
            raise ConnectionError("Postgres rớt giữa publish")
        return real(conn, table, rows, **kw)

    monkeypatch.setattr(publish, "upsert_rows", flaky)
    with pytest.raises(ConnectionError):
        publish.publish_gold(pg, gold_uri)
    with pg.cursor() as cur:
        cur.execute("SELECT count(*) AS n FROM alerts")
        assert cur.fetchone()["n"] == 0, "lỗi giữa chừng ⇒ rollback cả alerts đã upsert"

    monkeypatch.setattr(publish, "upsert_rows", real)
    sent = publish.publish_gold(pg, gold_uri)
    assert sent["alerts"] == current.num_rows, "không publish dòng ngoài snapshot"
    with pg.cursor() as cur:
        cur.execute("SELECT alert_id FROM alerts")
        assert "0xhalfdone:0" not in {r["alert_id"] for r in cur.fetchall()}
        cur.execute("SELECT run_id, silver_version FROM gold_publish")
        assert [r["silver_version"] for r in cur.fetchall()] == [0]


def _flow_df(spark, rows):
    """DataFrame đã enrich tối thiểu cho ``build_netflow``: (từ_entity, đến_entity, giá trị, ts)."""
    return spark.createDataFrame(
        rows,
        "from_entity_key string, from_entity_type string, to_entity_key string,"
        " to_entity_type string, token_symbol string, value_usd double, block_time long",
    )


@pytest.mark.parametrize("ts", [1_000_007, 1_000_020, 1_000_059, 1_000_060, 1_000_600])
def test_netflow_event_joins_exactly_the_windows_that_contain_it(spark, ts):
    """Cửa sổ trượt [start, start+W): sự kiện tại ts thuộc đúng W/step cửa sổ, và MỌI cửa sổ
    nó thuộc phải chứa nó (ts ∈ [start, start+W)) — kể cả khi ts không nằm đúng lưới."""
    from smbatch.rules.schema import load_config
    from smbatch.rules.transform import build_netflow

    config = load_config(GOLD_CONFIG)
    step, window = config.step_seconds, config.window_seconds
    df = _flow_df(spark, [("Jump", "FUND_MM", "Binance", "CEX", "USDT", 100.0, ts)])
    rows = [r.asDict() for r in build_netflow(df, config).collect()]
    out = [r for r in rows if r["entity_key"] == "Jump"]
    assert len(out) == window // step, "mỗi sự kiện thuộc đúng W/step cửa sổ"
    for row in out:
        start = row["window_start_ts"]
        assert start % step == 0
        assert start <= ts < start + window, f"cửa sổ {start} không chứa ts={ts}"
        assert row["outflow_usd"] == 100.0 and row["tx_out_count"] == 1


def test_netflow_sums_do_not_depend_on_row_order(spark):
    """GĐ6 DD3: cộng double theo thứ tự khác (silver chia file khác sau khi job bị giết và chạy
    lại) lệch chữ số cuối ⇒ gold không identical. Tổng decimal ⇒ bằng nhau từng bit (I3)."""
    import random

    from smbatch.rules.schema import load_config
    from smbatch.rules.transform import build_netflow, build_netflow_by_token

    config = load_config(GOLD_CONFIG)
    rng = random.Random(3)
    rows = [
        ("Jump", "FUND_MM", "Binance", "CEX", "USDT", rng.uniform(0, 1e7) / 7, 1_000_000 + i)
        for i in range(400)
    ]
    reversed_rows = list(reversed(rows))
    rng.shuffle(reversed_rows)

    def collect(build, data, parts):
        out = build(_flow_df(spark, data).repartition(parts), config)
        keys = [c for c in ("entity_key", "token_symbol", "window_start_ts") if c in out.columns]
        return [r.asDict() for r in out.orderBy(*keys).collect()]

    for build in (build_netflow, build_netflow_by_token):
        assert collect(build, rows, 1) == collect(build, reversed_rows, 7)


# --- T3.3c: rút lại trong gold (đổi trạng thái, không xóa) ---------------------------------


def test_gold_retracts_alert_when_threshold_rises_and_restores_it(spark, gold_env, tmp_path):
    """Chạy gold → nâng ngưỡng lên $2M ⇒ alert $1.5M của ④ thành ``retracted`` /
    ``below_threshold`` (dòng vẫn còn) → hạ ngưỡng lại ⇒ về ``final``, lý do null."""
    import yaml

    silver_uri = str(Path(gold_env["gold_uri"]).parent / "silver")
    gold_uri = str(tmp_path / "gold")
    raised = tmp_path / "gold_raised.yaml"
    doc = yaml.safe_load(GOLD_CONFIG.read_text(encoding="utf-8"))
    doc["alerts"]["threshold_usd"] = 2_000_000
    raised.write_text(yaml.safe_dump(doc), encoding="utf-8")
    partial_id = _key(gold_env["scenario_rows"][("mixed_flow", 3)])

    def run(config):
        stats = run_gold_batch(
            spark, silver_uri, gold_uri, registry_path=str(SEED_PATH), config_path=str(config)
        )
        rows = {r["alert_id"]: r for r in _rows(str(Path(gold_uri) / "alerts"))}
        return stats, rows

    stats, rows = run(GOLD_CONFIG)
    assert stats["alerts_retracted"] == 0 and rows[partial_id]["signal_state"] == "final"

    stats, rows = run(raised)
    assert stats["alerts"] == 2 and stats["alerts_retracted"] == 1
    assert len(rows) == 3, "rút lại không xóa dòng"
    retracted = rows[partial_id]
    assert (retracted["signal_state"], retracted["retract_reason"]) == (
        "retracted",
        "below_threshold",
    )
    assert retracted["threshold_usd"] == 1_000_000.0, "giữ giá trị lúc còn là alert"
    assert {r["signal_state"] for i, r in rows.items() if i != partial_id} == {"final"}

    stats, rows = run(raised)
    assert stats["alerts_retracted"] == 0, "đã retracted thì lượt sau không đếm lại"

    stats, rows = run(GOLD_CONFIG)
    assert (rows[partial_id]["signal_state"], rows[partial_id]["retract_reason"]) == ("final", None)
    assert stats["netflow_retracted"] == 0 and stats["netflow_by_token_retracted"] == 0


def _prev_alert(alert_id: str, price_usd: float = 1.0):
    from smbatch.rules.schema import G_ALERTS_SCHEMA

    tx_hash, log_index = alert_id.split(":")
    row = {f.name: None for f in G_ALERTS_SCHEMA.fields}
    row.update(
        alert_id=alert_id,
        tx_hash=tx_hash,
        log_index=int(log_index),
        price_usd=price_usd,
        severity="HIGH",
        signal_state="final",
    )
    return row


def test_retract_alerts_assigns_reason_from_current_data(spark):
    """Lý do theo thứ tự rule xét, dựa trên giao dịch trong dữ liệu mới (đã enrich)."""
    from pyspark.sql.types import StructType

    from smbatch.gold.retract import retract_alerts
    from smbatch.rules.schema import G_ALERTS_SCHEMA

    nullable = StructType([f.__class__(f.name, f.dataType, True) for f in G_ALERTS_SCHEMA.fields])
    ids = ["0xgone:0", "0xlabel:0", "0xsame:0", "0xnotcex:0", "0xprice:0", "0xthr:0", "0xkept:0"]
    previous = spark.createDataFrame(
        [_prev_alert(i) for i in ids] + [{**_prev_alert("0xold:0"), "signal_state": "retracted"}],
        nullable,
    )
    alerts = spark.createDataFrame([_prev_alert("0xkept:0")], nullable)
    enriched = spark.createDataFrame(
        [
            ("0xlabel", 0, "OTHER", "X", "CEX", "Binance", 1.0),
            ("0xsame", 0, "FUND_MM", "Jump", "CEX", "Jump", 1.0),
            ("0xnotcex", 0, "FUND_MM", "Jump", None, None, 1.0),
            ("0xprice", 0, "FUND_MM", "Jump", "CEX", "Binance", 0.5),
            ("0xthr", 0, "FUND_MM", "Jump", "CEX", "Binance", 1.0),
            ("0xkept", 0, "FUND_MM", "Jump", "CEX", "Binance", 1.0),
            ("0xold", 0, "FUND_MM", "Jump", "CEX", "Binance", 1.0),
        ],
        "tx_hash string, log_index long, from_entity_type string, from_entity_key string,"
        " to_entity_type string, to_entity_key string, price_usd double",
    )
    out = {
        r["alert_id"]: (r["signal_state"], r["retract_reason"])
        for r in retract_alerts(previous, alerts, enriched).collect()
    }
    assert out == {
        "0xgone:0": ("retracted", "source_missing"),
        "0xlabel:0": ("retracted", "label_changed"),
        "0xsame:0": ("retracted", "same_entity"),
        "0xnotcex:0": ("retracted", "not_cex_destination"),
        "0xprice:0": ("retracted", "price_revised"),
        "0xthr:0": ("retracted", "below_threshold"),
    }, "0xkept còn trong kết quả mới; 0xold đã retracted từ trước ⇒ không đụng"


def test_retract_windows_marks_missing_windows(spark):
    from smbatch.gold.retract import retract_windows

    schema = (
        "entity_key string, window_start_ts long, netflow_usd double, signal_state string,"
        " retract_reason string"
    )
    previous = spark.createDataFrame(
        [("Jump", 60, 1.0, "final", None), ("Jump", 120, 2.0, "final", None)], schema
    )
    windows = spark.createDataFrame([("Jump", 60, 5.0, "final", None)], schema)
    out = [
        r.asDict()
        for r in retract_windows(previous, windows, ["entity_key", "window_start_ts"]).collect()
    ]
    assert out == [
        {
            "entity_key": "Jump",
            "window_start_ts": 120,
            "netflow_usd": 2.0,
            "signal_state": "retracted",
            "retract_reason": "no_transactions",
        }
    ]


def test_write_gold_adds_columns_to_tables_created_before_t33c(spark, tmp_path):
    """Bảng gold cũ chưa có ``retract_reason`` ⇒ ``write_gold`` thêm cột rồi MERGE được."""
    from smbatch.gold.job import write_gold

    uri = str(tmp_path / "netflow")
    spark.createDataFrame(
        [("Jump", 60, "final")], "entity_key string, window_start_ts long, signal_state string"
    ).write.format("delta").save(uri)
    new = spark.createDataFrame(
        [("Jump", 60, "retracted", "no_transactions")],
        "entity_key string, window_start_ts long, signal_state string, retract_reason string",
    )
    write_gold(spark, new, uri, ["entity_key", "window_start_ts"])
    assert _rows(uri) == [
        {
            "entity_key": "Jump",
            "window_start_ts": 60,
            "signal_state": "retracted",
            "retract_reason": "no_transactions",
        }
    ]
