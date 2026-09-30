"""Ghi kịch bản synthetic vào SQLite + xuất expected outputs cho Bài 2."""

from __future__ import annotations

import json
from pathlib import Path

from simulator.db import record_scenario, upsert_transfers
from simulator.seeding.scenarios import Scenario


def seed_scenarios(conn, scenarios: list[Scenario], seed: int) -> int:
    """Ghi transfer vào bảng ``transfers`` (như dữ liệu thật) + ground truth mapping."""
    total = 0
    for scenario in scenarios:
        total += upsert_transfers(conn, scenario.rows)
        record_scenario(conn, scenario.scenario_id, seed, scenario.expected_flag, scenario.tags)
    return total


def expected_outputs_doc(scenarios: list[Scenario], seed: int) -> dict:
    return {
        "schema_version": "v1",
        "seed": seed,
        "scenarios": [
            {
                "scenario_id": scenario.scenario_id,
                "expected_flag": scenario.expected_flag,
                "transfers": [
                    {
                        "tx_hash": tag["tx_hash"],
                        "log_index": tag["log_index"],
                        "expectation": tag["expectation"],
                    }
                    for tag in scenario.tags
                ],
                **(
                    {"netflow_windows": scenario.netflow_windows}
                    if scenario.netflow_windows is not None
                    else {}
                ),
            }
            for scenario in scenarios
        ],
    }


def write_expected_outputs(scenarios: list[Scenario], seed: int, path: Path) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    doc = expected_outputs_doc(scenarios, seed)
    path.write_text(json.dumps(doc, indent=2) + "\n", encoding="utf-8")
    return path
