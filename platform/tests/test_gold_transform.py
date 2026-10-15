"""T2.4 AC: gold có dữ liệu sau khi replay synthetic + khớp ground truth.

Nguồn sự thật: ``config/expected_outputs.json`` (T1.5) — test đọc trực tiếp
JSON (không import module simulator: CI platform không cài simulator). Kịch bản
tái lập đúng ngữ nghĩa ``simulator.seeding.scenarios`` (USDT 1:1, block×12s):

- ① dump_direct $5M FUND_MM→CEX        → g_alerts CRITICAL (AD8-2: ≥ $5M)
- ② internal_transfer $5M same-entity  → KHÔNG alert, suppressed same_entity +1
- ③ dump_via_intermediary leg1/leg2    → base rule không false-alert (WS5 xử lý)
- ④ mixed_flow                         → g_netflow khớp netflow_windows trong JSON
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from deltalake import DeltaTable

from smplatform.batch.gold.job import run_gold_batch
from smplatform.batch.silver.schema import classify, parse_json
from smplatform.batch.silver.sink import write_batch
from smplatform.rules.schema import load_registry

REPO_ROOT = Path(__file__).parents[2]
SEED_PATH = REPO_ROOT / "config" / "seed_addresses.yaml"
GOLD_CONFIG = REPO_ROOT / "config" / "gold.yaml"
EXPECTED_OUTPUTS = REPO_ROOT / "config" / "expected_outputs.json"

START_BLOCK = 20_000_000
BLOCK_SPACING = 100  # mỗi kịch bản cách 100 block = 1200s
USDT_ADDRESS = "0xdac17f958d2ee523a2206206994597c13d831ec7"


def _roles() -> dict[str, dict]:
    registry = load_registry(SEED_PATH)
    funds = [label for label in registry if label.entity_type == "FUND_MM"]
    cexs = [label for label in registry if label.entity_type == "CEX"]
    others = [label for label in registry if label.entity_type == "OTHER"]
    fund = funds[0]
    same_name = [label for label in funds[1:] if label.entity_name == fund.entity_name]
    internal = same_name[0] if same_name else funds[1]
    return {
        "fund": fund,
        "internal": internal,
        "cex": cexs[0],
        "other": others[0],
    }


def _usdt_payload(
    seq: int, block_number: int, from_addr: str, to_addr: str, amount_usd: int
) -> str:
    import hashlib

    tx_hash = "0x" + hashlib.sha256(f"t24:{seq}:{block_number}".encode()).hexdigest()
    record = {
        "schema_version": "v1",
        "tx_hash": tx_hash,
        "log_index": 0,
        "block_number": block_number,
        "block_time": block_number * 12,
        "from_address": from_addr,
        "to_address": to_addr,
        "token_symbol": "USDT",
        "token_address": USDT_ADDRESS,
        "amount": f"{amount_usd}.0",
        "amount_raw": str(amount_usd * 10**6),
        "price_usd": 1.0,
        "value_usd": float(amount_usd),
        "source": "synthetic",
    }
    return json.dumps(record, separators=(",", ":"))


def _alert_id(payload: str) -> str:
    record = json.loads(payload)
    return f"{record['tx_hash']}:{record['log_index']}"


@pytest.fixture(scope="module")
def gold_env(spark, tmp_path_factory):
    """Seed silver bằng đường stream (classify → write_batch) rồi chạy gold batch."""
    roles = _roles()
    base = START_BLOCK

    def block(scenario_index: int, offset: int) -> int:
        return base + scenario_index * BLOCK_SPACING + offset

    payloads = {
        1: _usdt_payload(1, block(0, 0), roles["fund"].address, roles["cex"].address, 5_000_000),
        2: _usdt_payload(
            2, block(1, 0), roles["fund"].address, roles["internal"].address, 5_000_000
        ),
        3: _usdt_payload(3, block(2, 0), roles["fund"].address, roles["other"].address, 5_000_000),
        4: _usdt_payload(4, block(2, 5), roles["other"].address, roles["cex"].address, 5_000_000),
        5: _usdt_payload(5, block(3, 0), roles["cex"].address, roles["fund"].address, 2_000_000),
        6: _usdt_payload(6, block(3, 2), roles["fund"].address, roles["other"].address, 500_000),
        7: _usdt_payload(7, block(3, 55), roles["other"].address, roles["fund"].address, 300_000),
        8: _usdt_payload(8, block(3, 57), roles["fund"].address, roles["cex"].address, 1_500_000),
    }
    tmp = tmp_path_factory.mktemp("gold")
    silver_uri = str(tmp / "silver")
    batch_df = parse_json(
        spark.createDataFrame([(p,) for p in payloads.values()], "payload string")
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
    return {
        "roles": roles,
        "gold_uri": gold_uri,
        "stats": stats,
        "payloads": payloads,
        "t0_mixed": (block(3, 0)) * 12,
    }


def _rows(uri: str) -> list[dict]:
    return DeltaTable(uri).to_pyarrow_dataset().to_table().to_pylist()


def test_alerts_match_ground_truth(gold_env):
    alerts = _rows(str(Path(gold_env["gold_uri"]) / "alerts"))
    by_id = {r["alert_id"]: r for r in alerts}
    assert len(alerts) == 2  # ① và $1.5M của ④ — ②③ không alert

    dump = by_id[_alert_id(gold_env["payloads"][1])]
    assert dump["severity"] == "CRITICAL"  # AD8-2: value ≥ $5M
    assert dump["detection_rule"] == "static_threshold"
    assert dump["from_entity_key"] == gold_env["roles"]["fund"].entity_key
    assert dump["to_entity_key"] == gold_env["roles"]["cex"].entity_key
    assert dump["from_entity_type"] == "FUND_MM"
    assert dump["to_entity_type"] == "CEX"
    assert dump["signal_state"] == "final"
    assert dump["threshold_usd"] == 1_000_000.0

    partial = by_id[_alert_id(gold_env["payloads"][8])]
    assert partial["severity"] == "HIGH"  # $1.5M: qua rule nhưng dưới mốc CRITICAL

    for seq in (2, 3, 4):  # ② nội bộ + ③ hai chân — không có trong g_alerts
        assert _alert_id(gold_env["payloads"][seq]) not in by_id


def test_suppressed_only_metric_no_table(gold_env):
    stats = gold_env["stats"]
    assert stats["suppressed_same_entity"] == 1  # ② Jump→Jump (đích cùng entity)
    assert stats["suppressed_not_cex_destination"] == 1  # ③ leg1 FUND_MM→OTHER
    gold_dir = Path(gold_env["gold_uri"])
    assert not (gold_dir / "suppressed").exists()  # AD8(3): không có bảng


def test_netflow_matches_expected_outputs(gold_env):
    expected = json.loads(EXPECTED_OUTPUTS.read_text(encoding="utf-8"))
    mixed = next(s for s in expected["scenarios"] if s["scenario_id"] == "mixed_flow")
    windows = mixed["netflow_windows"]
    fund_key = gold_env["roles"]["fund"].entity_key
    rows = {
        r["window_start_ts"]: r
        for r in _rows(str(Path(gold_env["gold_uri"]) / "netflow"))
        if r["entity_key"] == fund_key
    }
    for window in windows:
        # JSON tính từ block_time của sự kiện đầu ④; lưới gold cùng gốc tại cửa sổ đầu
        start = gold_env["t0_mixed"] + (window["window_index"] - 1) * 600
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
