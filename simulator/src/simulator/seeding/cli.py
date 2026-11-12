"""Seeding CLI — seed 4 kịch bản synthetic vào SQLite của simulator.

Chạy:
    python -m simulator.seeding.cli --db simulator.db --seed 42 \
        [--start-block N] [--out config/expected_outputs.json] \
        [--stream-out config/synthetic_stream.jsonl] \
        [--addresses config/seed_addresses.yaml]

An toàn chạy lại: transfer upsert theo PK (tx_hash, log_index) — tx_hash chỉ phụ thuộc
(kịch bản, seed) nên re-seed cập nhật đúng bản ghi cũ; cùng seed + start_block luôn cho
cùng trạng thái DB, cùng 2 file xuất. ``block_time`` neo vào block thật cuối cùng trước
``start_block`` (contract §3.5). Hai file trong ``config/`` là nguồn đáp án DUY NHẤT.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

import yaml

from simulator.seeding.scenarios import (
    DEFAULT_START_BLOCK,
    DEFAULT_TIME_ANCHOR,
    build_scenarios,
)
from simulator.seeding.writer import seed_scenarios, write_expected_outputs, write_stream
from simulator.storage.sqlite import connect, real_time_anchor, upsert_seed_addresses


def load_entries(path: Path) -> list[dict]:
    doc = yaml.safe_load(path.read_text(encoding="utf-8"))
    return doc["addresses"]


def run(
    db_path: Path,
    seed: int,
    addresses_path: Path,
    out_path: Path,
    stream_path: Path,
    start_block: int | None = None,
) -> dict:
    entries = load_entries(addresses_path)
    conn = connect(db_path)
    upsert_seed_addresses(
        conn,
        [{"address": entry["address"], "source_label": entry["source_label"]} for entry in entries],
    )
    if start_block is None:
        real = real_time_anchor(conn, before_block=2**62)
        start_block = real[0] + 1000 if real else DEFAULT_START_BLOCK
    time_anchor = real_time_anchor(conn, before_block=start_block) or DEFAULT_TIME_ANCHOR
    scenarios = build_scenarios(seed, start_block, entries, time_anchor)
    inserted = seed_scenarios(conn, scenarios, seed)
    write_expected_outputs(scenarios, seed, start_block, time_anchor, out_path)
    write_stream(scenarios, stream_path)
    conn.close()
    last_block = max(row["block_number"] for scenario in scenarios for row in scenario.rows)
    return {
        "rows": inserted,
        "start_block": start_block,
        "time_anchor": time_anchor,
        "last_block": last_block,
        "out": str(out_path),
        "stream_out": str(stream_path),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", default="simulator.db", help="đường dẫn SQLite của simulator")
    parser.add_argument("--seed", type=int, default=42, help="seed determinism")
    parser.add_argument("--addresses", type=Path, default=Path("config/seed_addresses.yaml"))
    parser.add_argument("--out", type=Path, default=Path("config/expected_outputs.json"))
    parser.add_argument("--stream-out", type=Path, default=Path("config/synthetic_stream.jsonl"))
    parser.add_argument(
        "--start-block",
        type=int,
        default=None,
        help="mặc định: block thật lớn nhất + 1000 (hoặc 20_000_000 nếu DB rỗng)",
    )
    args = parser.parse_args(argv)

    summary = run(args.db, args.seed, args.addresses, args.out, args.stream_out, args.start_block)
    print(
        f"seeded: +{summary['rows']} rows, blocks "
        f"[{summary['start_block']}, {summary['last_block']}] in {args.db} "
        f"(time anchor {summary['time_anchor']}); "
        f"expected outputs -> {summary['out']}; stream -> {summary['stream_out']}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
