from __future__ import annotations

import json
import sqlite3
import time
import zlib
from pathlib import Path

SCHEMA_VERSION = 3

SCHEMA = """
CREATE TABLE IF NOT EXISTS transfers (
    tx_hash       TEXT    NOT NULL,
    log_index     INTEGER NOT NULL,
    block_number  INTEGER NOT NULL,
    block_time    INTEGER NOT NULL,
    from_address  TEXT    NOT NULL,
    to_address    TEXT,
    token_symbol  TEXT    NOT NULL
                    CHECK (token_symbol IN ('ETH', 'BNB', 'AVAX', 'USDT', 'USDC', 'WBTC')),
    token_address TEXT,
    amount_raw    TEXT    NOT NULL,
    decimals      INTEGER NOT NULL,
    PRIMARY KEY (tx_hash, log_index)
);
CREATE INDEX IF NOT EXISTS idx_transfers_from_block
    ON transfers (from_address, block_number);
CREATE INDEX IF NOT EXISTS idx_transfers_to_block
    ON transfers (to_address, block_number);
CREATE INDEX IF NOT EXISTS idx_transfers_block
    ON transfers (block_number, log_index);
CREATE TABLE IF NOT EXISTS raw_etherscan (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    address      TEXT    NOT NULL,
    module       TEXT    NOT NULL,
    fetched_at   INTEGER NOT NULL,
    payload_zlib BLOB    NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_raw_addr ON raw_etherscan (address, module);
CREATE TABLE IF NOT EXISTS seed_addresses (
    address      TEXT PRIMARY KEY,
    source_label TEXT    NOT NULL,
    added_at     INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS scenarios (
    scenario_id   TEXT PRIMARY KEY,
    seed          INTEGER NOT NULL,
    expected_flag TEXT    NOT NULL
);
CREATE TABLE IF NOT EXISTS scenario_transfers (
    tx_hash     TEXT    NOT NULL,
    log_index   INTEGER NOT NULL,
    scenario_id TEXT    NOT NULL REFERENCES scenarios (scenario_id),
    expectation TEXT    NOT NULL,
    PRIMARY KEY (tx_hash, log_index)
);
CREATE TABLE IF NOT EXISTS backfill_progress (
    address         TEXT    NOT NULL,
    module          TEXT    NOT NULL,
    last_done_block INTEGER NOT NULL,
    updated_at      INTEGER NOT NULL,
    PRIMARY KEY (address, module)
);
CREATE TABLE IF NOT EXISTS db_meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
"""

TOKEN_WHITELIST = ("ETH", "USDT", "USDC", "WBTC")
TOKEN_CONTRACTS = {
    "USDT": "0xdac17f958d2ee523a2206206994597c13d831ec7",
    "USDC": "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48",
    "WBTC": "0x2260fac5e5542a773aa44fbcfedf7c193bc2c599",
}


def get_db_metadata(conn: sqlite3.Connection) -> dict[str, str]:
    has_meta = conn.execute(
        "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'db_meta'"
    ).fetchone()
    if not has_meta:
        return {}
    rows = conn.execute("SELECT key, value FROM db_meta").fetchall()
    return {row["key"]: row["value"] for row in rows}


def validate_db_chain(
    conn: sqlite3.Connection, chain_id: int, chain_name: str | None = None
) -> None:
    meta = get_db_metadata(conn)
    if "chain_id" in meta:
        existing_chain_id = int(meta["chain_id"])
        if existing_chain_id != int(chain_id):
            existing_desc = (
                f"{meta.get('chain_name')} (id={existing_chain_id})"
                if "chain_name" in meta
                else f"chain_id={existing_chain_id}"
            )
            target_desc = f"{chain_name} (id={chain_id})" if chain_name else f"chain_id={chain_id}"
            raise ValueError(
                f"Xung đột cơ sở dữ liệu: DB đã được khởi tạo cho {existing_desc}, "
                f"không thể sử dụng cho {target_desc}!"
            )
    else:
        # Kiểm tra trường hợp DB cũ đã có dữ liệu nhưng thiếu metadata chain_id
        has_transfers = False
        has_progress = False
        tbl_transfers = conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='transfers'"
        ).fetchone()
        if tbl_transfers:
            row = conn.execute("SELECT COUNT(*) AS c FROM transfers").fetchone()
            has_transfers = (row["c"] > 0) if row else False

        tbl_prog = conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='backfill_progress'"
        ).fetchone()
        if tbl_prog:
            row = conn.execute("SELECT COUNT(*) AS c FROM backfill_progress").fetchone()
            has_progress = (row["c"] > 0) if row else False

        if (has_transfers or has_progress) and int(chain_id) != 1:
            target_desc = (
                f"{chain_name} (chain_id={chain_id})" if chain_name else f"chain_id={chain_id}"
            )
            raise ValueError(
                f"Bảo vệ dữ liệu: Cơ sở dữ liệu đã có dữ liệu hiện hữu nhưng thiếu metadata chain_id "
                f"(mặc định là Ethereum chain_id=1). Không thể âm thầm gán sang {target_desc}!"
            )


def set_db_chain_metadata(
    conn: sqlite3.Connection, chain_id: int, chain_name: str | None = None
) -> None:
    validate_db_chain(conn, chain_id, chain_name)
    if "chain_id" not in get_db_metadata(conn):
        conn.execute(
            "INSERT INTO db_meta (key, value) VALUES ('chain_id', ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            (str(chain_id),),
        )
        if chain_name:
            conn.execute(
                "INSERT INTO db_meta (key, value) VALUES ('chain_name', ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                (str(chain_name),),
            )
        conn.commit()


def connect(
    db_path: str | Path,
    chain_id: int | None = None,
    chain_name: str | None = None,
) -> sqlite3.Connection:
    path = Path(db_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    try:
        if chain_id is not None:
            validate_db_chain(conn, chain_id, chain_name)
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA busy_timeout=5000")
        migrate(conn)
        if chain_id is not None:
            set_db_chain_metadata(conn, chain_id, chain_name)
        return conn
    except Exception:
        conn.close()
        raise


def _migrate_transfers_v2_to_v3(conn: sqlite3.Connection) -> None:
    row = conn.execute(
        "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'transfers'"
    ).fetchone()
    if row is None or not row["sql"]:
        return
    sql = row["sql"]
    if "token_symbol IN ('ETH', 'USDT', 'USDC', 'WBTC')" in sql:
        conn.execute("PRAGMA foreign_keys = OFF")
        conn.execute(
            """
            CREATE TABLE transfers_v3 (
                tx_hash       TEXT    NOT NULL,
                log_index     INTEGER NOT NULL,
                block_number  INTEGER NOT NULL,
                block_time    INTEGER NOT NULL,
                from_address  TEXT    NOT NULL,
                to_address    TEXT,
                token_symbol  TEXT    NOT NULL
                                CHECK (token_symbol IN ('ETH', 'BNB', 'AVAX', 'USDT', 'USDC', 'WBTC')),
                token_address TEXT,
                amount_raw    TEXT    NOT NULL,
                decimals      INTEGER NOT NULL,
                PRIMARY KEY (tx_hash, log_index)
            )
            """
        )
        conn.execute(
            """
            INSERT INTO transfers_v3 (
                tx_hash, log_index, block_number, block_time,
                from_address, to_address, token_symbol, token_address,
                amount_raw, decimals
            )
            SELECT tx_hash, log_index, block_number, block_time,
                   from_address, to_address, token_symbol, token_address,
                   amount_raw, decimals
            FROM transfers
            """
        )
        conn.execute("DROP TABLE transfers")
        conn.execute("ALTER TABLE transfers_v3 RENAME TO transfers")
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_transfers_from_block ON transfers (from_address, block_number)"
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_transfers_to_block ON transfers (to_address, block_number)"
        )
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_transfers_block ON transfers (block_number, log_index)"
        )
        conn.execute("PRAGMA foreign_keys = ON")


def migrate(conn: sqlite3.Connection) -> None:
    _rename_legacy_raw(conn)
    _migrate_transfers_v2_to_v3(conn)
    conn.executescript(SCHEMA)
    _copy_legacy_raw(conn)
    conn.execute(
        "INSERT INTO db_meta (key, value) VALUES ('schema_version', ?) "
        "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        (str(SCHEMA_VERSION),),
    )
    conn.execute(
        "INSERT INTO db_meta (key, value) VALUES ('created_at', ?) ON CONFLICT(key) DO NOTHING",
        (str(int(time.time())),),
    )
    conn.commit()


def _rename_legacy_raw(conn: sqlite3.Connection) -> None:
    columns = conn.execute("PRAGMA table_info(raw_etherscan)").fetchall()
    if not columns:
        return
    names = {row["name"] for row in columns}
    if "payload_zlib" in names:
        return
    conn.execute("ALTER TABLE raw_etherscan RENAME TO raw_etherscan_v1")


def _copy_legacy_raw(conn: sqlite3.Connection) -> None:
    legacy = conn.execute(
        "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'raw_etherscan_v1'"
    ).fetchone()
    if legacy is None:
        return
    rows = conn.execute(
        "SELECT id, address, module, fetched_at, payload FROM raw_etherscan_v1"
    ).fetchall()
    conn.executemany(
        """
        INSERT INTO raw_etherscan (id, address, module, fetched_at, payload_zlib)
        VALUES (?, ?, ?, ?, ?)
        """,
        [
            (
                row["id"],
                row["address"],
                row["module"],
                row["fetched_at"],
                zlib.compress(row["payload"].encode("utf-8")),
            )
            for row in rows
        ],
    )
    conn.execute("DROP TABLE raw_etherscan_v1")


def upsert_transfers(conn: sqlite3.Connection, rows: list[dict]) -> int:
    if not rows:
        return 0
    before = conn.total_changes
    conn.executemany(
        """
        INSERT INTO transfers (
            tx_hash, log_index, block_number, block_time,
            from_address, to_address, token_symbol, token_address,
            amount_raw, decimals
        ) VALUES (
            :tx_hash, :log_index, :block_number, :block_time,
            :from_address, :to_address, :token_symbol, :token_address,
            :amount_raw, :decimals
        )
        ON CONFLICT(tx_hash, log_index) DO NOTHING
        """,
        rows,
    )
    conn.commit()
    return conn.total_changes - before


def save_raw(conn: sqlite3.Connection, address: str, module: str, payload: dict) -> None:
    conn.execute(
        "INSERT INTO raw_etherscan (address, module, fetched_at, payload_zlib) VALUES (?, ?, ?, ?)",
        (address, module, int(time.time()), zlib.compress(json.dumps(payload).encode("utf-8"))),
    )
    conn.commit()


def load_raw(conn: sqlite3.Connection, raw_id: int) -> dict:
    row = conn.execute("SELECT payload_zlib FROM raw_etherscan WHERE id = ?", (raw_id,)).fetchone()
    if row is None:
        raise KeyError(f"raw_etherscan id={raw_id} không tồn tại")
    return json.loads(zlib.decompress(row["payload_zlib"]).decode("utf-8"))


def upsert_seed_addresses(conn: sqlite3.Connection, entries: list[dict | str]) -> int:
    if not entries:
        return 0
    now = int(time.time())
    normalized = []
    for entry in entries:
        if isinstance(entry, str):
            normalized.append({"address": entry.lower(), "source_label": "seed", "added_at": now})
        elif isinstance(entry, dict):
            normalized.append(
                {
                    "address": entry["address"].lower(),
                    "source_label": entry.get("source_label") or entry.get("entity_type") or "seed",
                    "added_at": now,
                }
            )
    conn.executemany(
        """
        INSERT INTO seed_addresses (address, source_label, added_at)
        VALUES (:address, :source_label, :added_at)
        ON CONFLICT(address) DO UPDATE SET source_label = excluded.source_label
        """,
        normalized,
    )
    conn.commit()
    return len(entries)


def get_seed_addresses(conn: sqlite3.Connection) -> set[str]:
    return {row["address"] for row in conn.execute("SELECT address FROM seed_addresses")}


def record_progress(
    conn: sqlite3.Connection, address: str, module: str, last_done_block: int
) -> None:
    conn.execute(
        """
        INSERT INTO backfill_progress (address, module, last_done_block, updated_at)
        VALUES (?, ?, ?, ?)
        ON CONFLICT(address, module) DO UPDATE SET
            last_done_block = MAX(last_done_block, excluded.last_done_block),
            updated_at = excluded.updated_at
        """,
        (address, module, last_done_block, int(time.time())),
    )
    conn.commit()


def get_progress(conn: sqlite3.Connection, address: str, module: str) -> int | None:
    row = conn.execute(
        "SELECT last_done_block FROM backfill_progress WHERE address = ? AND module = ?",
        (address, module),
    ).fetchone()
    return int(row["last_done_block"]) if row else None


def record_scenario(
    conn: sqlite3.Connection,
    scenario_id: str,
    seed: int,
    expected_flag: str,
    tagged_rows: list[dict],
) -> None:
    conn.execute(
        """
        INSERT INTO scenarios (scenario_id, seed, expected_flag)
        VALUES (?, ?, ?)
        ON CONFLICT(scenario_id) DO UPDATE SET
            seed = excluded.seed, expected_flag = excluded.expected_flag
        """,
        (scenario_id, seed, expected_flag),
    )
    conn.executemany(
        """
        INSERT INTO scenario_transfers (tx_hash, log_index, scenario_id, expectation)
        VALUES (:tx_hash, :log_index, :scenario_id, :expectation)
        ON CONFLICT(tx_hash, log_index) DO UPDATE SET expectation = excluded.expectation
        """,
        [{**row, "scenario_id": scenario_id} for row in tagged_rows],
    )
    conn.commit()


def fetch_scenario_transfers(conn: sqlite3.Connection) -> list[dict]:
    rows = conn.execute(
        """
        SELECT s.scenario_id, s.seed, s.expected_flag,
               t.tx_hash, t.log_index, t.expectation
        FROM scenarios s
        JOIN scenario_transfers t ON t.scenario_id = s.scenario_id
        ORDER BY s.scenario_id ASC, t.tx_hash ASC, t.log_index ASC
        """
    ).fetchall()
    return [dict(row) for row in rows]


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
