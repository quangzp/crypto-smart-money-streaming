"""Ghi kịch bản synthetic vào SQLite + xuất stream và expected outputs cho Bài 2."""

from __future__ import annotations

import json
from pathlib import Path

from simulator.seeding.scenarios import Scenario, TimeAnchor
from simulator.storage.sqlite import record_scenario, upsert_transfers

STREAM_FIELDS = (
    "tx_hash",
    "log_index",
    "block_number",
    "block_time",
    "from_address",
    "to_address",
    "token_symbol",
    "token_address",
    "amount_raw",
    "decimals",
)


def stream_rows(scenarios: list[Scenario]) -> list[dict]:
    """Toàn bộ transfer của 4 kịch bản theo thứ tự sự kiện (block_number, log_index)."""
    rows: dict[tuple[str, int], dict] = {}
    for scenario in scenarios:
        for row in scenario.rows:
            key = (row["tx_hash"], row["log_index"])
            rows[key] = {field: row[field] for field in STREAM_FIELDS}
    return sorted(
        rows.values(),
        key=lambda row: (row["block_number"], row["log_index"], row["tx_hash"]),
    )


def write_stream(scenarios: list[Scenario], path: Path) -> Path:
    """Xuất stream JSONL — mỗi dòng 1 transfer, replay được không cần mock server."""
    path.parent.mkdir(parents=True, exist_ok=True)
    lines = [
        json.dumps(row, sort_keys=True, separators=(",", ":")) for row in stream_rows(scenarios)
    ]
    path.write_text("\n".join(lines) + "\n" if lines else "", encoding="utf-8")
    return path


def seed_scenarios(conn, scenarios: list[Scenario], seed: int) -> int:
    """Ghi transfer vào bảng ``transfers`` (như dữ liệu thật) + ground truth mapping."""
    total = 0
    for scenario in scenarios:
        total += upsert_transfers(conn, scenario.rows, update=True)
        record_scenario(conn, scenario.scenario_id, seed, scenario.expected_flag, scenario.tags)
    return total


def expected_outputs_doc(
    scenarios: list[Scenario], seed: int, start_block: int, time_anchor: TimeAnchor
) -> dict:
    """Ground truth duy nhất của synthetic — kèm đủ tham số để sinh lại byte-identical."""
    return {
        "schema_version": "v2",
        "seed": seed,
        "start_block": start_block,
        "time_anchor": {"block_number": time_anchor[0], "block_time": time_anchor[1]},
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


def write_expected_outputs(
    scenarios: list[Scenario], seed: int, start_block: int, time_anchor: TimeAnchor, path: Path
) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    doc = expected_outputs_doc(scenarios, seed, start_block, time_anchor)
    path.write_text(json.dumps(doc, indent=2) + "\n", encoding="utf-8")
    return path
