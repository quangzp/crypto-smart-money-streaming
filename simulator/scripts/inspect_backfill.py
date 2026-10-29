"""Read-only SQLite evidence for a backfill run; does not call an explorer API."""

from __future__ import annotations

import argparse
import json
import sqlite3
from decimal import Decimal
from pathlib import Path

EXPLORERS = {1: "etherscan.io", 8453: "basescan.org", 56: "bscscan.com", 43114: "snowscan.xyz"}


def inspect_db(path: Path, sample: int = 5) -> dict:
    if not path.is_file():
        raise ValueError(f"Không tìm thấy DB: {path}")
    conn = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    try:
        metadata = dict(conn.execute("SELECT key, value FROM db_meta"))
        chain_id = int(metadata.get("chain_id", 1))
        stats = dict(
            conn.execute(
                "SELECT count(*) AS transfers, min(block_number) AS first_block, "
                "max(block_number) AS last_block FROM transfers"
            ).fetchone()
        )
        examples = []
        for row in conn.execute(
            "SELECT * FROM transfers ORDER BY block_number, tx_hash, log_index LIMIT ?", (sample,)
        ):
            item = dict(row)
            # Construct from digits to avoid rounding uint256 values to Decimal's default precision.
            raw = item["amount_raw"]
            places = item["decimals"]
            amount = Decimal((0, tuple(int(n) for n in raw), -places))
            item["amount"] = format(amount, "f")
            host = EXPLORERS.get(chain_id)
            item["explorer_url"] = f"https://{host}/tx/{item['tx_hash']}" if host else None
            examples.append(item)
        return {
            "database": str(path),
            "metadata": metadata,
            **stats,
            "by_symbol": dict(
                conn.execute("SELECT token_symbol, count(*) FROM transfers GROUP BY token_symbol")
            ),
            "progress": [
                dict(row)
                for row in conn.execute(
                    "SELECT address, module, last_done_block FROM backfill_progress "
                    "ORDER BY address, module"
                )
            ],
            "samples": examples,
            "explorer_verified": False,
            "note": "Các link chỉ dùng để đối chiếu thủ công; script chưa xác minh trên explorer.",
        }
    finally:
        conn.close()


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, required=True)
    parser.add_argument("--sample", type=int, default=5)
    parser.add_argument("--out", type=Path, help="lưu cùng kết quả JSON ra file")
    args = parser.parse_args(argv)
    if args.sample < 0:
        parser.error("--sample phải >= 0")
    try:
        report = inspect_db(args.db, args.sample)
    except (ValueError, sqlite3.Error) as exc:
        parser.error(str(exc))
    text = json.dumps(report, indent=2, ensure_ascii=False)
    if args.out:
        if args.out.resolve() == args.db.resolve():
            parser.error("File báo cáo không được trùng đường dẫn DB.")
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(text + "\n", encoding="utf-8")
    print(text)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
