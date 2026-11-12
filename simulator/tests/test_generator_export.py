"""T1.5 — Generator v0: stream JSONL + expected outputs (deterministic, shape chuẩn).

Bảo chứng ở mức artifact: cùng seed → byte-identical; stream khớp ground truth;
shape row trùng với schema canonical `transfers` / Data API (10 trường); ``block_time``
cùng thang thời gian thật (contract §3.5). Nguồn đáp án DUY NHẤT là 2 file trong
``config/`` (do ``simulator.seeding.cli`` sinh) — test sinh lại từ tham số lưu trong
``config/expected_outputs.json`` và so byte-identical.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

import yaml

from simulator.seeding.scenarios import (
    DEFAULT_START_BLOCK,
    DEFAULT_TIME_ANCHOR,
    block_time_at,
    build_scenarios,
)
from simulator.seeding.writer import (
    STREAM_FIELDS,
    expected_outputs_doc,
    stream_rows,
    write_expected_outputs,
    write_stream,
)

ROOT = Path(__file__).parents[2]
SEED_YAML = ROOT / "config" / "seed_addresses.yaml"
GOLDEN_STREAM = ROOT / "config" / "synthetic_stream.jsonl"
GOLDEN_EXPECTED = ROOT / "config" / "expected_outputs.json"
SEED = 42

ADDRESS_RE = re.compile(r"^0x[0-9a-f]{40}$")
TX_HASH_RE = re.compile(r"^0x[0-9a-f]{64}$")
USDT_ADDRESS = "0xdac17f958d2ee523a2206206994597c13d831ec7"


def _entries() -> list[dict]:
    return yaml.safe_load(SEED_YAML.read_text(encoding="utf-8"))["addresses"]


def _scenarios(seed: int = SEED):
    return build_scenarios(seed, DEFAULT_START_BLOCK, _entries(), DEFAULT_TIME_ANCHOR)


def _write_expected(scenarios, path: Path) -> Path:
    return write_expected_outputs(scenarios, SEED, DEFAULT_START_BLOCK, DEFAULT_TIME_ANCHOR, path)


def _read_jsonl(path: Path) -> list[dict]:
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


def test_same_seed_artifacts_byte_identical(tmp_path: Path) -> None:
    write_stream(_scenarios(), tmp_path / "a.jsonl")
    _write_expected(_scenarios(), tmp_path / "a.json")
    write_stream(_scenarios(), tmp_path / "b.jsonl")
    _write_expected(_scenarios(), tmp_path / "b.json")
    assert (tmp_path / "a.jsonl").read_bytes() == (tmp_path / "b.jsonl").read_bytes()
    assert (tmp_path / "a.json").read_bytes() == (tmp_path / "b.json").read_bytes()


def test_stream_sorted_unique_and_complete(tmp_path: Path) -> None:
    stream = write_stream(_scenarios(), tmp_path / "stream.jsonl")
    rows = _read_jsonl(stream)
    keys = [(row["tx_hash"], row["log_index"]) for row in rows]
    assert len(rows) == 16  # 4 kịch bản: 1 + 1 + (8 lịch sử + 2 chân) + 4
    assert len(set(keys)) == len(keys)
    event_order = [(row["block_number"], row["log_index"]) for row in rows]
    assert event_order == sorted(event_order)


def test_stream_rows_match_expected_tags(tmp_path: Path) -> None:
    scenarios = _scenarios()
    stream = write_stream(scenarios, tmp_path / "stream.jsonl")
    expected = _write_expected(scenarios, tmp_path / "expected.json")
    stream_keys = {(row["tx_hash"], row["log_index"]) for row in _read_jsonl(stream)}
    doc = json.loads(expected.read_text(encoding="utf-8"))
    tagged_keys = {
        (tr["tx_hash"], tr["log_index"])
        for scenario in doc["scenarios"]
        for tr in scenario["transfers"]
    }
    assert stream_keys == tagged_keys


def test_stream_row_shape_canonical(tmp_path: Path) -> None:
    stream = write_stream(_scenarios(), tmp_path / "stream.jsonl")
    for row in _read_jsonl(stream):
        assert set(row.keys()) == set(STREAM_FIELDS)
        assert TX_HASH_RE.match(row["tx_hash"])
        assert ADDRESS_RE.match(row["from_address"])
        assert row["to_address"] is None or ADDRESS_RE.match(row["to_address"])
        assert re.fullmatch(r"[0-9]+", row["amount_raw"])
        assert row["token_symbol"] == "USDT"
        assert row["token_address"] == USDT_ADDRESS
        assert row["decimals"] == 6
        assert row["block_time"] == block_time_at(row["block_number"], DEFAULT_TIME_ANCHOR)


def test_expected_doc_structure_and_ac2_filter(tmp_path: Path) -> None:
    doc = expected_outputs_doc(_scenarios(), SEED, DEFAULT_START_BLOCK, DEFAULT_TIME_ANCHOR)
    assert doc["schema_version"] == "v2"
    assert doc["seed"] == SEED
    assert doc["start_block"] == DEFAULT_START_BLOCK
    assert [scenario["scenario_id"] for scenario in doc["scenarios"]] == [
        "dump_direct",
        "internal_transfer",
        "dump_via_intermediary",
        "mixed_flow",
    ]
    internal = next(
        scenario for scenario in doc["scenarios"] if scenario["scenario_id"] == "internal_transfer"
    )
    assert internal["expected_flag"] == "MUST_FILTER"
    assert all(tr["expectation"] == "MUST_FILTER" for tr in internal["transfers"])


def test_config_answer_files_match_generator() -> None:
    """``config/`` là nguồn đáp án duy nhất: sinh lại từ tham số lưu trong chính file JSON."""
    doc = json.loads(GOLDEN_EXPECTED.read_text(encoding="utf-8"))
    anchor = (doc["time_anchor"]["block_number"], doc["time_anchor"]["block_time"])
    scenarios = build_scenarios(doc["seed"], doc["start_block"], _entries(), anchor)
    lines = [
        json.dumps(row, sort_keys=True, separators=(",", ":")) for row in stream_rows(scenarios)
    ]
    assert GOLDEN_STREAM.read_text(encoding="utf-8") == "\n".join(lines) + "\n"
    assert doc == expected_outputs_doc(scenarios, doc["seed"], doc["start_block"], anchor)
    # contract §3.5: synthetic nằm SAU block neo ⇒ block_time đơn điệu với data thật
    assert min(row["block_number"] for row in stream_rows(scenarios)) > anchor[0]
