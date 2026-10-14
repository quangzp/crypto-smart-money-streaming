"""Sinh golden fixtures synthetic dùng chung cho Bài 2 (B/C/D).

Chạy từ repo root:
    python scripts/build_synthetic_fixtures.py

Xuất 2 file deterministic (seed=42, start_block=DEFAULT_START_BLOCK):
    tests/fixtures/synthetic_v1/stream.jsonl           — 8 transfer, JSONL
    tests/fixtures/synthetic_v1/expected_outputs.json  — ground truth ALERT/MUST_FILTER/NETFLOW

Chạy lại với cùng seed phải cho byte-identical (được bảo chứng bởi test).
"""

from __future__ import annotations

import sys
from pathlib import Path

import yaml

ROOT = Path(__file__).parents[1]
sys.path.insert(0, str(ROOT / "simulator" / "src"))

from simulator.seeding.scenarios import DEFAULT_START_BLOCK, build_scenarios
from simulator.seeding.writer import write_expected_outputs, write_stream

SEED = 42
FIXTURE_DIR = ROOT / "tests" / "fixtures" / "synthetic_v1"


def main() -> int:
    entries = yaml.safe_load((ROOT / "config" / "seed_addresses.yaml").read_text(encoding="utf-8"))[
        "addresses"
    ]
    scenarios = build_scenarios(SEED, DEFAULT_START_BLOCK, entries)
    stream = write_stream(scenarios, FIXTURE_DIR / "stream.jsonl")
    expected = write_expected_outputs(scenarios, SEED, FIXTURE_DIR / "expected_outputs.json")
    print(f"fixtures -> {stream} + {expected} (seed={SEED})")
    return 0


if __name__ == "__main__":
    sys.exit(main())
