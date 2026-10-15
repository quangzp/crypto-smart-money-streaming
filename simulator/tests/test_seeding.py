"""Seeding deterministic + ground truth khớp DB + phục vụ qua HTTP (không network)."""

from __future__ import annotations

import json
from pathlib import Path

import yaml
from fastapi.testclient import TestClient

from simulator.db import connect, fetch_scenario_transfers
from simulator.seeding.cli import run
from simulator.seeding.scenarios import (
    ALERT_AMOUNT_USD,
    BLOCKS_PER_SCENARIO,
    DEFAULT_START_BLOCK,
    pick_roles,
)
from simulator.server.app import SimulatorState, create_data_app

ROOT = Path(__file__).parents[2]
SEED_YAML = ROOT / "config" / "seed_addresses.yaml"
START_BLOCK = DEFAULT_START_BLOCK


def _seed(tmp_path: Path, name: str, seed: int) -> None:
    run(
        db_path=tmp_path / f"{name}.db",
        seed=seed,
        addresses_path=SEED_YAML,
        out_path=tmp_path / f"{name}.json",
        stream_path=tmp_path / f"{name}.jsonl",
        start_block=START_BLOCK,
    )


def _all_transfers(conn) -> list[tuple]:
    return [
        tuple(row)
        for row in conn.execute(
            """
            SELECT tx_hash, log_index, block_number, block_time, from_address,
                   to_address, token_symbol, amount_raw, decimals
            FROM transfers ORDER BY tx_hash, log_index
            """
        )
    ]


def test_same_seed_identical(tmp_path) -> None:
    _seed(tmp_path, "a", 42)
    _seed(tmp_path, "b", 42)
    conn_a, conn_b = connect(tmp_path / "a.db"), connect(tmp_path / "b.db")
    assert _all_transfers(conn_a) == _all_transfers(conn_b)
    assert fetch_scenario_transfers(conn_a) == fetch_scenario_transfers(conn_b)
    doc_a = json.loads((tmp_path / "a.json").read_text(encoding="utf-8"))
    doc_b = json.loads((tmp_path / "b.json").read_text(encoding="utf-8"))
    assert doc_a == doc_b
    assert doc_a["seed"] == 42


def test_different_seed_disjoint_hashes(tmp_path) -> None:
    _seed(tmp_path, "a", 42)
    _seed(tmp_path, "b", 7)
    hashes_a = {row[0] for row in _all_transfers(connect(tmp_path / "a.db"))}
    hashes_b = {row[0] for row in _all_transfers(connect(tmp_path / "b.db"))}
    assert hashes_a.isdisjoint(hashes_b)


def test_all_four_scenarios_present(tmp_path) -> None:
    _seed(tmp_path, "s", 42)
    conn = connect(tmp_path / "s.db")
    scenario_ids = {t["scenario_id"] for t in fetch_scenario_transfers(conn)}
    assert scenario_ids == {
        "dump_direct",
        "internal_transfer",
        "dump_via_intermediary",
        "mixed_flow",
    }


def test_internal_transfer_marked_must_filter(tmp_path) -> None:
    _seed(tmp_path, "s", 42)
    tags = fetch_scenario_transfers(connect(tmp_path / "s.db"))
    internal = [t for t in tags if t["scenario_id"] == "internal_transfer"]
    assert internal
    assert all(t["expectation"] == "MUST_FILTER" for t in internal)


def test_intermediary_has_deposit_history_and_fund_leg_is_alert(tmp_path) -> None:
    """③ (T3.0f): X là ví không nhãn, có ≥ 3 lần chuyển tiếp vào hot wallet của MỘT sàn
    trong 24h trước khi quỹ chuyển $5M vào X ⇒ đích: leg FUND_MM → X = ALERT."""
    _seed(tmp_path, "s", 42)
    conn = connect(tmp_path / "s.db")
    rows = conn.execute(
        """
        SELECT st.expectation, t.from_address, t.to_address, t.block_time, t.amount_raw
        FROM scenario_transfers st JOIN transfers t USING (tx_hash, log_index)
        WHERE st.scenario_id = 'dump_via_intermediary' ORDER BY t.block_number, t.tx_hash
        """
    ).fetchall()
    seed = {
        e["address"] for e in yaml.safe_load(SEED_YAML.read_text(encoding="utf-8"))["addresses"]
    }
    roles = pick_roles(yaml.safe_load(SEED_YAML.read_text(encoding="utf-8"))["addresses"])
    alert = [r for r in rows if r["expectation"] == "ALERT"]
    assert len(alert) == 1 and alert[0]["from_address"] == roles.fund
    intermediary = alert[0]["to_address"]
    assert intermediary not in seed, "ví trung gian phải chưa có nhãn"
    forwards = [
        r
        for r in rows
        if r["expectation"] == "DEPOSIT_HISTORY" and r["from_address"] == intermediary
    ]
    assert len(forwards) >= 3 and {r["to_address"] for r in forwards} == {roles.cex}
    assert forwards[2]["block_time"] - forwards[0]["block_time"] <= 24 * 3600
    assert max(r["block_time"] for r in forwards) < alert[0]["block_time"]
    leg2 = [r for r in rows if r["expectation"] == "NO_ALERT"]
    assert len(leg2) == 1 and leg2[0]["from_address"] == intermediary


def test_tagged_rows_exist_in_transfers(tmp_path) -> None:
    _seed(tmp_path, "s", 42)
    conn = connect(tmp_path / "s.db")
    for tag in fetch_scenario_transfers(conn):
        found = conn.execute(
            "SELECT 1 FROM transfers WHERE tx_hash = ? AND log_index = ?",
            (tag["tx_hash"], tag["log_index"]),
        ).fetchone()
        assert found is not None


def test_dump_direct_amount_and_roles(tmp_path) -> None:
    _seed(tmp_path, "s", 42)
    conn = connect(tmp_path / "s.db")
    entries = yaml.safe_load(SEED_YAML.read_text(encoding="utf-8"))["addresses"]
    roles = pick_roles(entries)
    rows = conn.execute(
        """
        SELECT t.* FROM transfers t
        JOIN scenario_transfers st ON st.tx_hash = t.tx_hash AND st.log_index = t.log_index
        WHERE st.scenario_id = 'dump_direct'
        """
    ).fetchall()
    assert len(rows) == 1
    assert rows[0]["token_symbol"] == "USDT"
    assert int(rows[0]["amount_raw"]) == ALERT_AMOUNT_USD * 10**6
    assert rows[0]["from_address"] == roles.fund
    assert rows[0]["to_address"] == roles.cex


def test_expected_outputs_match_db(tmp_path) -> None:
    _seed(tmp_path, "s", 42)
    conn = connect(tmp_path / "s.db")
    doc = json.loads((tmp_path / "s.json").read_text(encoding="utf-8"))
    db_tags = {
        (t["scenario_id"], t["tx_hash"], t["log_index"], t["expectation"])
        for t in fetch_scenario_transfers(conn)
    }
    doc_tags = {
        (s["scenario_id"], tr["tx_hash"], tr["log_index"], tr["expectation"])
        for s in doc["scenarios"]
        for tr in s["transfers"]
    }
    assert db_tags == doc_tags
    assert {s["scenario_id"] for s in doc["scenarios"]} == {
        "dump_direct",
        "internal_transfer",
        "dump_via_intermediary",
        "mixed_flow",
    }


def test_mixed_flow_netflow_windows(tmp_path) -> None:
    _seed(tmp_path, "s", 42)
    doc = json.loads((tmp_path / "s.json").read_text(encoding="utf-8"))
    mixed = next(s for s in doc["scenarios"] if s["scenario_id"] == "mixed_flow")
    windows = mixed["netflow_windows"]
    assert [w["netflow_usd"] for w in windows] == [1_500_000, -1_200_000]
    assert windows[1]["from_block_time"] - windows[0]["from_block_time"] == 600


def test_scenarios_served_via_http(tmp_path) -> None:
    _seed(tmp_path, "s", 42)
    db = tmp_path / "s.db"
    state = SimulatorState(str(db))
    state.clock.set_speed(0.000001)
    state.clock.seek(START_BLOCK + 4 * BLOCKS_PER_SCENARIO)
    client = TestClient(create_data_app(state))
    conn = connect(db)
    alert_tag = next(t for t in fetch_scenario_transfers(conn) if t["scenario_id"] == "dump_direct")
    row = conn.execute(
        "SELECT from_address, block_number FROM transfers WHERE tx_hash = ?",
        (alert_tag["tx_hash"],),
    ).fetchone()
    body = client.get(
        "/v1/transfers",
        params={
            "address": row["from_address"],
            "from_block": row["block_number"],
            "limit": 10,
        },
    )
    assert body.status_code == 200
    served = body.json()["transfers"]
    assert alert_tag["tx_hash"] in {t["tx_hash"] for t in served}
    blocks = [t["block_number"] for t in served]
    assert blocks == sorted(blocks)
