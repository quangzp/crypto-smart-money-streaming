"""Con trỏ đã chốt + lease theo dải block của batch ingest (T3.0b).

Mô hình: khoảng block ``[start_block, target]`` (``target = head − N``) được chia thành
các **dải** cố định kích thước; mỗi worker ``claim`` một dải, kéo `/v3/transfers`, ghi
raw + bronze rồi ``complete``. Worker chết giữa chừng → lease hết hạn → worker khác
claim lại đúng dải đó (bronze có thể trùng, silver dedup — at-least-once).

- ``committed_through()`` = block lớn nhất sao cho mọi block ``≤`` nó đã ``done`` liên
  tục từ ``start_block`` — chính là "con trỏ đã chốt" (bất biến: không bao giờ vượt
  ``target`` đã dùng để claim).
- Postgres cho phép nhiều worker song song (HPA, T3.5); ``InMemoryRangeStore`` cho test.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Protocol

DDL = """
CREATE TABLE IF NOT EXISTS ingest_streams (
    stream       TEXT PRIMARY KEY,
    start_block  BIGINT NOT NULL
);
CREATE TABLE IF NOT EXISTS ingest_ranges (
    stream            TEXT        NOT NULL REFERENCES ingest_streams (stream),
    from_block        BIGINT      NOT NULL,
    to_block          BIGINT      NOT NULL,
    status            TEXT        NOT NULL CHECK (status IN ('leased', 'done')),
    owner             TEXT        NOT NULL,
    lease_expires_at  DOUBLE PRECISION NOT NULL,
    rows              BIGINT      NOT NULL DEFAULT 0,
    pages             BIGINT      NOT NULL DEFAULT 0,
    attempts          INTEGER     NOT NULL DEFAULT 1,
    PRIMARY KEY (stream, from_block)
);
"""


@dataclass(frozen=True)
class Range:
    from_block: int
    to_block: int
    attempt: int = 1


class RangeStore(Protocol):
    def claim(self, target: int, owner: str) -> Range | None:
        """Lấy một dải việc (lease hết hạn trước, rồi dải mới) hoặc None nếu hết việc."""

    def complete(self, claimed: Range, rows: int, pages: int) -> None: ...

    def committed_through(self) -> int | None:
        """Block lớn nhất đã chốt liên tục từ ``start_block`` (None nếu chưa có dải nào)."""


class InMemoryRangeStore:
    """Cài đặt trong bộ nhớ — cùng ngữ nghĩa với Postgres, dùng cho unit test."""

    def __init__(
        self,
        start_block: int,
        range_blocks: int,
        lease_seconds: float = 300.0,
        clock=time.time,
    ) -> None:
        self.start_block = start_block
        self.range_blocks = range_blocks
        self.lease_seconds = lease_seconds
        self.clock = clock
        # from_block -> dict(to_block, status, owner, lease_expires_at, rows, pages, attempts)
        self.ranges: dict[int, dict] = {}

    def claim(self, target: int, owner: str) -> Range | None:
        now = self.clock()
        for from_block in sorted(self.ranges):
            entry = self.ranges[from_block]
            if entry["status"] == "leased" and entry["lease_expires_at"] < now:
                entry.update(owner=owner, lease_expires_at=now + self.lease_seconds)
                entry["attempts"] += 1
                return Range(from_block, entry["to_block"], entry["attempts"])
        next_from = (
            max(entry["to_block"] for entry in self.ranges.values()) + 1
            if self.ranges
            else self.start_block
        )
        if next_from > target:
            return None
        to_block = min(next_from + self.range_blocks - 1, target)
        self.ranges[next_from] = {
            "to_block": to_block,
            "status": "leased",
            "owner": owner,
            "lease_expires_at": now + self.lease_seconds,
            "rows": 0,
            "pages": 0,
            "attempts": 1,
        }
        return Range(next_from, to_block)

    def complete(self, claimed: Range, rows: int, pages: int) -> None:
        self.ranges[claimed.from_block].update(status="done", rows=rows, pages=pages)

    def committed_through(self) -> int | None:
        through = None
        expected = self.start_block
        for from_block in sorted(self.ranges):
            entry = self.ranges[from_block]
            if from_block != expected or entry["status"] != "done":
                break
            through = entry["to_block"]
            expected = through + 1
        return through


class PostgresRangeStore:
    """Con trỏ + lease bền trong Postgres; an toàn cho nhiều worker (``SKIP LOCKED``)."""

    def __init__(
        self,
        conn,
        stream: str,
        start_block: int,
        range_blocks: int,
        lease_seconds: float = 300.0,
    ) -> None:
        self.conn = conn
        self.stream = stream
        self.range_blocks = range_blocks
        self.lease_seconds = lease_seconds
        with conn.cursor() as cur:
            cur.execute(DDL)
            # start_block chỉ ghi lần đầu — chạy lại với giá trị khác KHÔNG dời con trỏ đã chốt
            cur.execute(
                "INSERT INTO ingest_streams (stream, start_block) VALUES (%s, %s) "
                "ON CONFLICT (stream) DO NOTHING",
                (stream, start_block),
            )
            cur.execute("SELECT start_block FROM ingest_streams WHERE stream = %s", (stream,))
            self.start_block = int(cur.fetchone()["start_block"])
        conn.commit()

    def claim(self, target: int, owner: str) -> Range | None:
        now = time.time()
        with self.conn.transaction(), self.conn.cursor() as cur:
            cur.execute(
                """
                SELECT from_block, to_block, attempts FROM ingest_ranges
                WHERE stream = %s AND status = 'leased' AND lease_expires_at < %s
                ORDER BY from_block LIMIT 1 FOR UPDATE SKIP LOCKED
                """,
                (self.stream, now),
            )
            expired = cur.fetchone()
            if expired is not None:
                attempts = int(expired["attempts"]) + 1
                cur.execute(
                    """
                    UPDATE ingest_ranges
                    SET owner = %s, lease_expires_at = %s, attempts = %s
                    WHERE stream = %s AND from_block = %s
                    """,
                    (owner, now + self.lease_seconds, attempts, self.stream, expired["from_block"]),
                )
                return Range(int(expired["from_block"]), int(expired["to_block"]), attempts)
            # dải mới: tuần tự hoá việc cấp dải bằng advisory lock theo stream
            cur.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (self.stream,))
            cur.execute(
                "SELECT COALESCE(MAX(to_block) + 1, %s) AS next_from "
                "FROM ingest_ranges WHERE stream = %s",
                (self.start_block, self.stream),
            )
            next_from = int(cur.fetchone()["next_from"])
            if next_from > target:
                return None
            to_block = min(next_from + self.range_blocks - 1, target)
            cur.execute(
                """
                INSERT INTO ingest_ranges
                    (stream, from_block, to_block, status, owner, lease_expires_at)
                VALUES (%s, %s, %s, 'leased', %s, %s)
                """,
                (self.stream, next_from, to_block, owner, now + self.lease_seconds),
            )
            return Range(next_from, to_block)

    def complete(self, claimed: Range, rows: int, pages: int) -> None:
        with self.conn.transaction(), self.conn.cursor() as cur:
            cur.execute(
                """
                UPDATE ingest_ranges SET status = 'done', rows = %s, pages = %s
                WHERE stream = %s AND from_block = %s
                """,
                (rows, pages, self.stream, claimed.from_block),
            )

    def committed_through(self) -> int | None:
        with self.conn.transaction(), self.conn.cursor() as cur:
            cur.execute(
                "SELECT from_block, to_block, status FROM ingest_ranges "
                "WHERE stream = %s ORDER BY from_block",
                (self.stream,),
            )
            through = None
            expected = self.start_block
            for row in cur.fetchall():
                if int(row["from_block"]) != expected or row["status"] != "done":
                    break
                through = int(row["to_block"])
                expected = through + 1
            return through
