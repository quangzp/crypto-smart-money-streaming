"""SQLite storage — "db riêng" của Bài 1 Data Simulator.

Lưu các lớp:
- ``transfers``: dữ liệu canonical (backfill Etherscan thật + seeding synthetic) —
  nguồn cấp duy nhất của Data API, không phân biệt nguồn gốc.
- ``raw_etherscan``: payload thô Etherscan (nén zlib) — audit để sửa transform mà
  không scrape lại.
- ``seed_addresses``: mirror của ``config/seed_addresses.yaml`` — phục vụ validate
  tham số ``address`` của Data API (dữ liệu kỹ thuật, không phải label nghiệp vụ).
- ``scenarios`` + ``scenario_transfers``: ground truth của kịch bản synthetic,
  ánh xạ ``(tx_hash, log_index)`` → expectation để xuất expected outputs cho Bài 2.
- ``backfill_progress``: watermark (address, module) → block hoàn thành, để resume
  nhanh thay vì quét lại từ ``--start-block``.
- ``db_meta``: schema version + metadata vận hành.

Versioning: ``SCHEMA_VERSION`` trong ``db_meta``; ``migrate()`` nâng DB cũ lên v2
(idempotent — gọi lại an toàn).
"""

from __future__ import annotations

import json
import sqlite3
import time
import zlib
from pathlib import Path

SCHEMA_VERSION = 2

SCHEMA = """
CREATE TABLE IF NOT EXISTS transfers (
    tx_hash       TEXT    NOT NULL,
    log_index     INTEGER NOT NULL,
    block_number  INTEGER NOT NULL,
    block_time    INTEGER NOT NULL,
    from_address  TEXT    NOT NULL,
    to_address    TEXT,
    token_symbol  TEXT    NOT NULL
                    CHECK (token_symbol IN ('ETH', 'USDT', 'USDC', 'WBTC')),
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
CREATE INDEX IF NOT EXISTS idx_transfers_total_key
    ON transfers (block_number, log_index, tx_hash);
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


def connect(db_path: str | Path) -> sqlite3.Connection:
    path = Path(db_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=5000")
    migrate(conn)
    return conn


def migrate(conn: sqlite3.Connection) -> None:
    """Nâng schema DB hiện có lên ``SCHEMA_VERSION`` (idempotent)."""
    _rename_legacy_raw(conn)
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
    """v1→v2: bảng ``raw_etherscan`` cũ (cột payload TEXT) đổi tên tạm."""
    columns = conn.execute("PRAGMA table_info(raw_etherscan)").fetchall()
    if not columns:
        return
    names = {row["name"] for row in columns}
    if "payload_zlib" in names:
        return
    conn.execute("ALTER TABLE raw_etherscan RENAME TO raw_etherscan_v1")


def _copy_legacy_raw(conn: sqlite3.Connection) -> None:
    """Nén lại payload JSON của bảng legacy rồi drop."""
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


def upsert_transfers(conn: sqlite3.Connection, rows: list[dict], update: bool = False) -> int:
    """Ghi transfer theo PK (tx_hash, log_index); ``update=True`` ghi đè field của bản
    ghi đã có (re-seed synthetic khi đổi ``block_time``), mặc định giữ bản cũ."""
    if not rows:
        return 0
    on_conflict = (
        """DO UPDATE SET
            block_number = excluded.block_number, block_time = excluded.block_time,
            from_address = excluded.from_address, to_address = excluded.to_address,
            token_symbol = excluded.token_symbol, token_address = excluded.token_address,
            amount_raw = excluded.amount_raw, decimals = excluded.decimals"""
        if update
        else "DO NOTHING"
    )
    before = conn.total_changes
    # ON CONFLICT mục tiêu (không dùng INSERT OR IGNORE) để CHECK whitelist token
    # vẫn raise IntegrityError thay vì bị nuốt như một conflict.
    conn.executemany(
        f"""
        INSERT INTO transfers (
            tx_hash, log_index, block_number, block_time,
            from_address, to_address, token_symbol, token_address,
            amount_raw, decimals
        ) VALUES (
            :tx_hash, :log_index, :block_number, :block_time,
            :from_address, :to_address, :token_symbol, :token_address,
            :amount_raw, :decimals
        )
        ON CONFLICT(tx_hash, log_index) {on_conflict}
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


def upsert_seed_addresses(conn: sqlite3.Connection, entries: list[dict]) -> int:
    """Mirror seed list vào DB. ``entries``: {address, source_label}."""
    if not entries:
        return 0
    now = int(time.time())
    conn.executemany(
        """
        INSERT INTO seed_addresses (address, source_label, added_at)
        VALUES (:address, :source_label, :added_at)
        ON CONFLICT(address) DO UPDATE SET source_label = excluded.source_label
        """,
        [{"added_at": now, **entry} for entry in entries],
    )
    conn.commit()
    return len(entries)


def get_seed_addresses(conn: sqlite3.Connection) -> set[str]:
    return {row["address"] for row in conn.execute("SELECT address FROM seed_addresses")}


def record_progress(
    conn: sqlite3.Connection, address: str, module: str, last_done_block: int
) -> None:
    """Watermark resume: chỉ tiến về trước (MAX), cho phép trang về muộn."""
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
    """Ghi ground truth kịch bản. ``tagged_rows``: {tx_hash, log_index, expectation}."""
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


def real_time_anchor(conn: sqlite3.Connection, before_block: int) -> tuple[int, int] | None:
    """Block thật (không thuộc kịch bản synthetic) lớn nhất ``< before_block`` cùng
    ``block_time`` — neo thời gian cho synthetic (contract §3.5)."""
    row = conn.execute(
        """
        SELECT t.block_number AS block, MIN(t.block_time) AS time
        FROM transfers t
        WHERE t.block_number = (
            SELECT MAX(block_number) FROM transfers
            WHERE block_number < :before
              AND (tx_hash, log_index) NOT IN (SELECT tx_hash, log_index FROM scenario_transfers)
        )
        """,
        {"before": before_block},
    ).fetchone()
    if row is None or row["block"] is None:
        return None
    return int(row["block"]), int(row["time"])


def block_range(conn: sqlite3.Connection) -> tuple[int, int]:
    row = conn.execute(
        "SELECT MIN(block_number) AS lo, MAX(block_number) AS hi FROM transfers"
    ).fetchone()
    lo = row["lo"] if row and row["lo"] is not None else 0
    hi = row["hi"] if row and row["hi"] is not None else 0
    return int(lo), int(hi)


_TRANSFER_COLUMNS = """
    tx_hash, log_index, block_number, block_time,
    from_address, to_address, token_symbol, token_address,
    amount_raw, decimals
"""


def block_time_of(conn: sqlite3.Connection, block_number: int) -> int | None:
    row = conn.execute(
        "SELECT MIN(block_time) AS t FROM transfers WHERE block_number = ?", (block_number,)
    ).fetchone()
    return int(row["t"]) if row and row["t"] is not None else None


def fetch_whole_blocks(
    conn: sqlite3.Connection,
    from_block: int,
    to_block: int,
    min_rows: int,
) -> list[dict]:
    """Bản ghi của các block vật lý ``[from_block, to_block]``, ít nhất ``min_rows`` dòng
    (nếu còn), luôn gồm **trọn** block cuối — cho phép sort lại trong từng block mà không
    bỏ sót bản ghi (Data API v3, tx_hash phục vụ có thể khác tx_hash gốc)."""
    rows = conn.execute(
        f"""
        SELECT {_TRANSFER_COLUMNS}
        FROM transfers
        WHERE block_number >= :from_block AND block_number <= :to_block
        ORDER BY block_number ASC, log_index ASC, tx_hash ASC
        LIMIT :limit
        """,
        {"from_block": from_block, "to_block": to_block, "limit": min_rows},
    ).fetchall()
    result = [dict(row) for row in rows]
    if len(result) < min_rows or not result:
        return result
    last_block = result[-1]["block_number"]
    tail = conn.execute(
        f"""
        SELECT {_TRANSFER_COLUMNS}
        FROM transfers
        WHERE block_number = :block
        ORDER BY log_index ASC, tx_hash ASC
        """,
        {"block": last_block},
    ).fetchall()
    return [row for row in result if row["block_number"] != last_block] + [
        dict(row) for row in tail
    ]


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
