"""Backfill CLI — scrape Etherscan thật vào SQLite của simulator.

Chạy:
    ETHERSCAN_API_KEY=... python -m simulator.backfill.cli \
        --addresses config/seed_addresses.yaml --db simulator.db \
        [--start-block 0] [--pace 5] [--offset 10000]

Resume: chạy lại là an toàn — watermark ``backfill_progress`` tiếp tục từ block
đã hoàn thành; PK (tx_hash, log_index) + INSERT OR IGNORE bảo đảm không trùng;
raw payload vẫn được ghi thêm (nén zlib) để kiểm toán.
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

import yaml

from simulator.backfill.etherscan import EtherscanClient, transform_token_tx, transform_tx
from simulator.db import connect, get_progress, record_progress, save_raw, upsert_transfers

END_BLOCK_SENTINEL = 99_999_999


def load_addresses(path: Path) -> list[str]:
    doc = yaml.safe_load(path.read_text(encoding="utf-8"))
    return [entry["address"] for entry in doc["addresses"]]


def backfill_module(client: EtherscanClient, conn, address: str, module: str, args) -> int:
    transform = transform_tx if module == "txlist" else transform_token_tx
    done = get_progress(conn, address, module)
    start_block = max(args.start_block, done + 1) if done is not None else args.start_block
    total = 0
    page = 1
    while True:
        if module == "txlist":
            payload = client.account_txs(address, start_block, args.end_block, page, args.offset)
        else:
            payload = client.token_transfers(
                address, start_block, args.end_block, page, args.offset
            )
        save_raw(conn, address, module, payload)
        entries = payload.get("result") or []
        if str(payload.get("status")) == "0" or not entries:
            break
        rows = [row for entry in entries if (row := transform(entry)) is not None]
        total += upsert_transfers(conn, rows)
        record_progress(conn, address, module, max(int(entry["blockNumber"]) for entry in entries))
        if len(entries) < args.offset:
            break
        page += 1
    return total


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--addresses", type=Path, required=True, help="config/seed_addresses.yaml")
    parser.add_argument("--db", default="simulator.db", help="đường dẫn SQLite của simulator")
    parser.add_argument("--api-key", default=os.environ.get("ETHERSCAN_API_KEY"))
    parser.add_argument("--start-block", type=int, default=0)
    parser.add_argument("--end-block", type=int, default=END_BLOCK_SENTINEL)
    parser.add_argument("--pace", type=float, default=5.0, help="request/giây tối đa (AC: ≤5)")
    parser.add_argument("--offset", type=int, default=10_000, help="số bản ghi mỗi trang")
    args = parser.parse_args(argv)

    if not args.api_key:
        parser.error("cần --api-key hoặc biến môi trường ETHERSCAN_API_KEY")

    addresses = load_addresses(args.addresses)
    conn = connect(args.db)
    client = EtherscanClient(api_key=args.api_key, pace_per_sec=args.pace)

    for index, address in enumerate(addresses, start=1):
        native = backfill_module(client, conn, address, "txlist", args)
        tokens = backfill_module(client, conn, address, "tokentx", args)
        print(f"[{index}/{len(addresses)}] {address}: +{native} native, +{tokens} token (deduped)")

    lo, hi = conn.execute("SELECT MIN(block_number), MAX(block_number) FROM transfers").fetchone()
    print(f"done: block range [{lo}, {hi}] in {args.db}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
