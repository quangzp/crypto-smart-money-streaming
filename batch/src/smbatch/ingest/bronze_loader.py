"""Loader raw → bronze (quyết định 2026-10-16): bronze **suy ra từ raw zone**, giữ mọi bản ghi.

Batch ingest chỉ ghi raw zone và đánh dấu dải ``done`` trong Postgres (``ingest_ranges``). Loader
lấy các dải đã ``done`` mà chưa có trong ``bronze_loads``, đọc từng trang raw của dải, tách mảng
``transfers`` thành dòng bronze v2 (``bronze.bronze_rows_from_page`` — không kiểm tra, không lọc),
ghi bronze **một lần cho mỗi dải** rồi mới đánh dấu đã nạp. Chết giữa chừng ⇒ dải được nạp lại,
bronze có thể trùng — silver dedup theo ``dedup_key`` (at-least-once, giống batch ingest).

Dựng lại bronze từ raw: dùng ``--bronze-uri`` mới, hoặc xoá các dòng của stream trong
``bronze_loads`` + bảng bronze rồi chạy lại.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass

from smplatform.ingest.bronze import BRONZE_V2_SCHEMA, bronze_rows_from_page, write_bronze
from smplatform.ingest.rawzone import RawZone

logger = logging.getLogger(__name__)

DDL = """
CREATE TABLE IF NOT EXISTS bronze_loads (
    stream      TEXT        NOT NULL,
    from_block  BIGINT      NOT NULL,
    to_block    BIGINT      NOT NULL,
    pages       INTEGER     NOT NULL,
    rows        BIGINT      NOT NULL,
    loaded_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (stream, from_block)
);
"""


@dataclass
class LoadStats:
    ranges: int = 0
    pages: int = 0
    rows: int = 0

    def as_dict(self) -> dict:
        return dict(self.__dict__)


class BronzeLoader:
    def __init__(
        self,
        conn,
        stream: str,
        raw_zone: RawZone,
        bronze_uri: str,
        storage_options: dict[str, str] | None = None,
    ) -> None:
        self.conn = conn
        self.stream = stream
        self.raw_zone = raw_zone
        self.bronze_uri = bronze_uri
        self.storage_options = storage_options
        with conn.cursor() as cur:
            cur.execute(DDL)
        conn.commit()

    def pending(self) -> list[tuple[int, int]]:
        """Dải đã ingest xong (``done``) nhưng chưa nạp bronze, tăng dần."""
        with self.conn.cursor() as cur:
            cur.execute("SELECT to_regclass('ingest_ranges') AS t")
            if cur.fetchone()["t"] is None:
                self.conn.commit()
                return []
            cur.execute(
                """
                SELECT r.from_block, r.to_block FROM ingest_ranges r
                LEFT JOIN bronze_loads b ON b.stream = r.stream AND b.from_block = r.from_block
                WHERE r.stream = %s AND r.status = 'done' AND b.from_block IS NULL
                ORDER BY r.from_block
                """,
                (self.stream,),
            )
            rows = [(int(r["from_block"]), int(r["to_block"])) for r in cur.fetchall()]
        self.conn.commit()
        return rows

    def load_range(self, from_block: int, to_block: int) -> tuple[int, int]:
        """Nạp một dải; trả về (số trang, số dòng bronze)."""
        pages = self.raw_zone.list_pages(from_block, to_block)
        rows: list[dict] = []
        for page_no, path in enumerate(pages):
            text = self.raw_zone.read_page_text(path)
            rows.extend(bronze_rows_from_page(text, from_block, to_block, page_no))
        written = write_bronze(
            rows, self.bronze_uri, storage_options=self.storage_options, schema=BRONZE_V2_SCHEMA
        )
        with self.conn.transaction(), self.conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO bronze_loads (stream, from_block, to_block, pages, rows)
                VALUES (%s, %s, %s, %s, %s) ON CONFLICT (stream, from_block) DO NOTHING
                """,
                (self.stream, from_block, to_block, len(pages), written),
            )
        return len(pages), written

    def run_once(self) -> LoadStats:
        stats = LoadStats()
        for from_block, to_block in self.pending():
            pages, rows = self.load_range(from_block, to_block)
            stats.ranges += 1
            stats.pages += pages
            stats.rows += rows
            logger.info(
                "bronze nạp dải [%s, %s]: %s trang, %s dòng", from_block, to_block, pages, rows
            )
        return stats
