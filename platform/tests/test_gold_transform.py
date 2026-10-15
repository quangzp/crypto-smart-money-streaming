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
from decimal import Decimal
from pathlib import Path

import pytest
from deltalake import DeltaTable

from smplatform.batch.gold.job import run_gold_batch
from smplatform.batch.silver.schema import classify, parse_json
from smplatform.batch.silver.sink import write_batch
from smplatform.rules.schema import load_config, load_registry

REPO_ROOT = Path(__file__).parents[2]
SEED_PATH = REPO_ROOT / "config" / "seed_addresses.yaml"
GOLD_CONFIG = REPO_ROOT / "config" / "gold.yaml"
EXPECTED_OUTPUTS = REPO_ROOT / "config" / "expected_outputs.json"
SYNTHETIC_STREAM = REPO_ROOT / "config" / "synthetic_stream.jsonl"


def _transfer_v1(row: dict) -> str:
    """Bản ghi Data API → Transfer v1 như quality gate sinh ra (USDT giá 1.0)."""
    amount = Decimal(row["amount_raw"]) / (Decimal(10) ** row["decimals"])
    record = {
        "schema_version": "v1",
        "tx_hash": row["tx_hash"],
        "log_index": row["log_index"],
        "block_number": row["block_number"],
        "block_time": row["block_time"],
        "from_address": row["from_address"],
        "to_address": row["to_address"],
        "token_symbol": row["token_symbol"],
        "token_address": row["token_address"],
        "amount": str(amount),
        "amount_raw": row["amount_raw"],
        "price_usd": 1.0,
        "value_usd": float(amount),
        "source": "synthetic",
    }
    return json.dumps(record, separators=(",", ":"))


def _key(row: dict) -> str:
    return f"{row['tx_hash']}:{row['log_index']}"


@pytest.fixture(scope="module")
def gold_env(spark, tmp_path_factory):
    """Seed silver bằng đường làm sạch (classify → write_batch) rồi chạy gold batch."""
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
    batch_df = parse_json(
        spark.createDataFrame([(_transfer_v1(row),) for row in rows], "payload string")
    )
    silver_df, quarantine_df = classify(batch_df)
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
    from smplatform.batch.gold.publish import publish_gold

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
    from smplatform.rules.schema import load_config
    from smplatform.rules.transform import build_netflow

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
