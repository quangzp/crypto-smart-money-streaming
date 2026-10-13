"""State store của poller — SQLite chuẩn thư viện, watermark per address.

``poll_progress(address) → next_block``: block đầu tiên CHƯA poll xong.
Advance sau khi records đã produce/ghi bronze (at-least-once: crash giữa chừng
→ refetch một phần, dedup ở consumer theo ``dedup_key`` — AD2 foreachBatch).
"""

from __future__ import annotations

import sqlite3
import time
from pathlib import Path


def connect(db_path: str | Path) -> sqlite3.Connection:
    path = Path(db_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=5000")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS poll_progress (
            address     TEXT PRIMARY KEY,
            next_block  INTEGER NOT NULL,
            updated_at  INTEGER NOT NULL
        )
        """
    )
    conn.commit()
    return conn


def get_watermark(conn: sqlite3.Connection, address: str) -> int | None:
    row = conn.execute(
        "SELECT next_block FROM poll_progress WHERE address = ?", (address,)
    ).fetchone()
    return int(row["next_block"]) if row else None


def set_watermark(conn: sqlite3.Connection, address: str, next_block: int) -> None:
    conn.execute(
        """
        INSERT INTO poll_progress (address, next_block, updated_at)
        VALUES (?, ?, ?)
        ON CONFLICT(address) DO UPDATE SET
            next_block = MAX(next_block, excluded.next_block),
            updated_at = excluded.updated_at
        """,
        (address, next_block, int(time.time())),
    )
    conn.commit()


def reset_watermark(conn: sqlite3.Connection, address: str, block: int) -> None:
    """Ghi đè watermark (cho phép lùi) — chỉ khi nguồn rewind (mock loop/seek)."""
    conn.execute(
        """
        INSERT INTO poll_progress (address, next_block, updated_at)
        VALUES (?, ?, ?)
        ON CONFLICT(address) DO UPDATE SET
            next_block = excluded.next_block,
            updated_at = excluded.updated_at
        """,
        (address, block, int(time.time())),
    )
    conn.commit()
