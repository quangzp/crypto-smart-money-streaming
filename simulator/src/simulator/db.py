"""SQLite storage — "db riêng" của Bài 1 Data Simulator.

Lưu hai lớp:
- ``transfers``: dữ liệu canonical do backfill biến đổi từ Etherscan thật.
- ``raw_etherscan``: payload thô nhận được (để backfill sửa transform mà không scrape lại).
"""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

SCHEMA = """
CREATE TABLE IF NOT EXISTS transfers (
    tx_hash       TEXT    NOT NULL,
    log_index     INTEGER NOT NULL,
    block_number  INTEGER NOT NULL,
    block_time    INTEGER NOT NULL,
    from_address  TEXT    NOT NULL,
    to_address    TEXT,
    token_symbol  TEXT    NOT NULL,
    token_address TEXT,
    amount_raw    TEXT    NOT NULL,
    decimals      INTEGER NOT NULL,
    PRIMARY KEY (tx_hash, log_index)
);
CREATE INDEX IF NOT EXISTS idx_transfers_from_block
    ON transfers (from_address, block_number);
CREATE INDEX IF NOT EXISTS idx_transfers_to_block
    ON transfers (to_address, block_number);
CREATE TABLE IF NOT EXISTS raw_etherscan (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    address     TEXT    NOT NULL,
    module      TEXT    NOT NULL,
    fetched_at  INTEGER NOT NULL,
    payload     TEXT    NOT NULL
);
"""

TOKEN_WHITELIST = ("ETH", "USDT", "USDC", "WBTC")


def connect(db_path: str | Path) -> sqlite3.Connection:
    path = Path(db_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.executescript(SCHEMA)
    conn.commit()
    return conn


def upsert_transfers(conn: sqlite3.Connection, rows: list[dict]) -> int:
    if not rows:
        return 0
    conn.executemany(
        """
        INSERT OR IGNORE INTO transfers (
            tx_hash, log_index, block_number, block_time,
            from_address, to_address, token_symbol, token_address,
            amount_raw, decimals
        ) VALUES (
            :tx_hash, :log_index, :block_number, :block_time,
            :from_address, :to_address, :token_symbol, :token_address,
            :amount_raw, :decimals
        )
        """,
        rows,
    )
    conn.commit()
    return conn.total_changes


def save_raw(conn: sqlite3.Connection, address: str, module: str, payload: dict) -> None:
    import time

    conn.execute(
        "INSERT INTO raw_etherscan (address, module, fetched_at, payload) VALUES (?, ?, ?, ?)",
        (address, module, int(time.time()), json.dumps(payload)),
    )
    conn.commit()


def block_range(conn: sqlite3.Connection) -> tuple[int, int]:
    row = conn.execute(
        "SELECT MIN(block_number) AS lo, MAX(block_number) AS hi FROM transfers"
    ).fetchone()
    lo = row["lo"] if row and row["lo"] is not None else 0
    hi = row["hi"] if row and row["hi"] is not None else 0
    return int(lo), int(hi)


def fetch_transfers(
    conn: sqlite3.Connection,
    address: str,
    from_block: int,
    to_block: int,
    limit: int,
) -> list[dict]:
    rows = conn.execute(
        """
        SELECT tx_hash, log_index, block_number, block_time,
               from_address, to_address, token_symbol, token_address,
               amount_raw, decimals
        FROM transfers
        WHERE (from_address = :address OR to_address = :address)
          AND block_number >= :from_block
          AND block_number <= :to_block
        ORDER BY block_number ASC, log_index ASC
        LIMIT :limit
        """,
        {
            "address": address,
            "from_block": from_block,
            "to_block": to_block,
            "limit": limit,
        },
    ).fetchall()
    return [dict(row) for row in rows]
