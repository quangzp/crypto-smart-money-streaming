from __future__ import annotations

import datetime as dt
import hashlib
import sqlite3
from dataclasses import dataclass
from typing import Any


@dataclass
class LedgerRecord:
    delivery_key: str
    alert_id: str
    payload: str
    payload_hash: str
    status: str
    skip_reason: str | None
    attempts: int
    next_attempt_at: dt.datetime | None
    discord_message_id: str | None
    nonce: str | None
    created_at: dt.datetime
    last_attempt_at: dt.datetime | None
    sent_at: dt.datetime | None
    last_error: str | None


@dataclass
class DLQRecord:
    id: int
    delivery_key: str
    alert_id: str
    payload: str
    reason: str
    error_detail: str | None
    created_at: dt.datetime
    published_at: dt.datetime | None


class DeliveryLedger:
    def __init__(self, db_path: str = "delivery_ledger.sqlite3") -> None:
        self.db_path = db_path
        self._init_db()

    def _get_connection(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=10.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("PRAGMA busy_timeout=5000;")
        return conn

    def _init_db(self) -> None:
        with self._get_connection() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS delivery_ledger (
                    delivery_key TEXT PRIMARY KEY,
                    alert_id TEXT NOT NULL,
                    payload TEXT NOT NULL,
                    payload_hash TEXT NOT NULL,
                    status TEXT NOT NULL,
                    skip_reason TEXT,
                    attempts INTEGER NOT NULL DEFAULT 0,
                    next_attempt_at TIMESTAMP,
                    discord_message_id TEXT,
                    nonce TEXT,
                    created_at TIMESTAMP NOT NULL,
                    last_attempt_at TIMESTAMP,
                    sent_at TIMESTAMP,
                    last_error TEXT
                )
                """
            )
            conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_delivery_status_next
                ON delivery_ledger(status, next_attempt_at);
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS dlq_outbox (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    delivery_key TEXT NOT NULL,
                    alert_id TEXT NOT NULL,
                    payload TEXT NOT NULL,
                    reason TEXT NOT NULL,
                    error_detail TEXT,
                    created_at TIMESTAMP NOT NULL,
                    published_at TIMESTAMP
                )
                """
            )
            conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_dlq_published
                ON dlq_outbox(published_at);
                """
            )

    def record_event(
        self,
        delivery_key: str,
        alert_id: str,
        payload: str,
        initial_status: str = "pending",
        skip_reason: str | None = None,
    ) -> tuple[bool, str]:
        """Atomically record event. Returns (is_new, current_status)."""
        payload_hash = hashlib.sha256(payload.encode("utf-8")).hexdigest()
        now = dt.datetime.now(dt.UTC).isoformat()

        with self._get_connection() as conn:
            conn.execute("BEGIN IMMEDIATE;")
            row = conn.execute(
                "SELECT status FROM delivery_ledger WHERE delivery_key = ?",
                (delivery_key,),
            ).fetchone()
            if row is not None:
                conn.execute("COMMIT;")
                return False, str(row["status"])

            conn.execute(
                """
                INSERT INTO delivery_ledger (
                    delivery_key, alert_id, payload, payload_hash, status,
                    skip_reason, attempts, next_attempt_at, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, 0, ?, ?)
                """,
                (
                    delivery_key,
                    alert_id,
                    payload,
                    payload_hash,
                    initial_status,
                    skip_reason,
                    now if initial_status == "pending" else None,
                    now,
                ),
            )
            conn.execute("COMMIT;")
            return True, initial_status

    def claim_pending_records(
        self, limit: int = 10, now: dt.datetime | None = None
    ) -> list[LedgerRecord]:
        if now is None:
            now = dt.datetime.now(dt.UTC)
        now_str = now.isoformat()

        with self._get_connection() as conn:
            cursor = conn.execute(
                """
                SELECT * FROM delivery_ledger
                WHERE status IN ('pending', 'retry')
                  AND (next_attempt_at IS NULL OR next_attempt_at <= ?)
                ORDER BY created_at ASC
                LIMIT ?
                """,
                (now_str, limit),
            )
            rows = cursor.fetchall()
            return [self._row_to_record(r) for r in rows]

    def mark_sending(self, delivery_key: str, nonce: str) -> None:
        now = dt.datetime.now(dt.UTC).isoformat()
        with self._get_connection() as conn:
            conn.execute(
                """
                UPDATE delivery_ledger
                SET status = 'sending',
                    nonce = ?,
                    attempts = attempts + 1,
                    last_attempt_at = ?
                WHERE delivery_key = ?
                """,
                (nonce, now, delivery_key),
            )

    def mark_sent(self, delivery_key: str, discord_message_id: str) -> None:
        now = dt.datetime.now(dt.UTC).isoformat()
        with self._get_connection() as conn:
            conn.execute(
                """
                UPDATE delivery_ledger
                SET status = 'sent',
                    discord_message_id = ?,
                    sent_at = ?,
                    last_error = NULL
                WHERE delivery_key = ?
                """,
                (discord_message_id, now, delivery_key),
            )

    def mark_retry(
        self, delivery_key: str, next_attempt_at: dt.datetime, last_error: str
    ) -> None:
        now = dt.datetime.now(dt.UTC).isoformat()
        with self._get_connection() as conn:
            conn.execute(
                """
                UPDATE delivery_ledger
                SET status = 'retry',
                    next_attempt_at = ?,
                    last_error = ?,
                    last_attempt_at = ?
                WHERE delivery_key = ?
                """,
                (next_attempt_at.isoformat(), last_error, now, delivery_key),
            )

    def mark_dead(
        self, delivery_key: str, reason: str, error_detail: str | None = None
    ) -> None:
        now = dt.datetime.now(dt.UTC).isoformat()
        with self._get_connection() as conn:
            conn.execute("BEGIN IMMEDIATE;")
            row = conn.execute(
                "SELECT alert_id, payload FROM delivery_ledger WHERE delivery_key = ?",
                (delivery_key,),
            ).fetchone()
            if row is not None:
                alert_id, payload = row["alert_id"], row["payload"]
                conn.execute(
                    """
                    INSERT INTO dlq_outbox (delivery_key, alert_id, payload, reason, error_detail, created_at)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (delivery_key, alert_id, payload, reason, error_detail, now),
                )
            conn.execute(
                """
                UPDATE delivery_ledger
                SET status = 'dead',
                    last_error = ?,
                    last_attempt_at = ?
                WHERE delivery_key = ?
                """,
                (reason if not error_detail else f"{reason}: {error_detail}", now, delivery_key),
            )
            conn.execute("COMMIT;")

    def mark_uncertain(self, delivery_key: str, last_error: str) -> None:
        now = dt.datetime.now(dt.UTC).isoformat()
        with self._get_connection() as conn:
            conn.execute(
                """
                UPDATE delivery_ledger
                SET status = 'uncertain',
                    last_error = ?,
                    last_attempt_at = ?
                WHERE delivery_key = ?
                """,
                (last_error, now, delivery_key),
            )

    def mark_skipped(self, delivery_key: str, reason: str) -> None:
        with self._get_connection() as conn:
            conn.execute(
                """
                UPDATE delivery_ledger
                SET status = 'skipped',
                    skip_reason = ?
                WHERE delivery_key = ?
                """,
                (reason, delivery_key),
            )

    def get_record(self, delivery_key: str) -> LedgerRecord | None:
        with self._get_connection() as conn:
            row = conn.execute(
                "SELECT * FROM delivery_ledger WHERE delivery_key = ?",
                (delivery_key,),
            ).fetchone()
            if row is None:
                return None
            return self._row_to_record(row)

    def get_uncommitted_dlq(self, limit: int = 50) -> list[DLQRecord]:
        with self._get_connection() as conn:
            cursor = conn.execute(
                """
                SELECT * FROM dlq_outbox
                WHERE published_at IS NULL
                ORDER BY id ASC
                LIMIT ?
                """,
                (limit,),
            )
            return [
                DLQRecord(
                    id=r["id"],
                    delivery_key=r["delivery_key"],
                    alert_id=r["alert_id"],
                    payload=r["payload"],
                    reason=r["reason"],
                    error_detail=r["error_detail"],
                    created_at=self._parse_dt(r["created_at"]),
                    published_at=self._parse_dt(r["published_at"]),
                )
                for r in cursor.fetchall()
            ]

    def mark_dlq_published(self, dlq_id: int) -> None:
        now = dt.datetime.now(dt.UTC).isoformat()
        with self._get_connection() as conn:
            conn.execute(
                "UPDATE dlq_outbox SET published_at = ? WHERE id = ?",
                (now, dlq_id),
            )

    def count_by_status(self) -> dict[str, int]:
        with self._get_connection() as conn:
            cursor = conn.execute(
                "SELECT status, count(*) as cnt FROM delivery_ledger GROUP BY status"
            )
            return {r["status"]: r["cnt"] for r in cursor.fetchall()}

    @staticmethod
    def _parse_dt(v: Any) -> dt.datetime | None:
        if not v:
            return None
        if isinstance(v, dt.datetime):
            return v
        return dt.datetime.fromisoformat(str(v).replace("Z", "+00:00"))

    def _row_to_record(self, r: sqlite3.Row) -> LedgerRecord:
        return LedgerRecord(
            delivery_key=r["delivery_key"],
            alert_id=r["alert_id"],
            payload=r["payload"],
            payload_hash=r["payload_hash"],
            status=r["status"],
            skip_reason=r["skip_reason"],
            attempts=r["attempts"],
            next_attempt_at=self._parse_dt(r["next_attempt_at"]),
            discord_message_id=r["discord_message_id"],
            nonce=r["nonce"],
            created_at=self._parse_dt(r["created_at"]) or dt.datetime.now(dt.UTC),
            last_attempt_at=self._parse_dt(r["last_attempt_at"]),
            sent_at=self._parse_dt(r["sent_at"]),
            last_error=r["last_error"],
        )
