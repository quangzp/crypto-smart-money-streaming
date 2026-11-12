"""Kết nối Postgres dùng chung (kho phục vụ + con trỏ/lease của batch ingest).

DSN đọc từ ``POSTGRES_DSN``; mặc định trỏ tới Postgres của ``docker-compose.dev.yml``
(user/password/db ``smart_money``, cổng 5432). ``ensure_schema`` chạy DDL idempotent
(``CREATE … IF NOT EXISTS``) nên gọi lúc khởi động service nào cũng được.
"""

from __future__ import annotations

import os

import psycopg
from psycopg.rows import dict_row

DEFAULT_DSN = "postgresql://smart_money:smart_money_dev@localhost:5432/smart_money"


def dsn_from_env() -> str:
    return os.environ.get("POSTGRES_DSN", DEFAULT_DSN)


def connect(dsn: str | None = None, *, schema: str | None = None) -> psycopg.Connection:
    """Mở kết nối autocommit=False; ``schema`` đặt ``search_path`` (test cô lập theo schema)."""
    options = f"-c search_path={schema}" if schema else None
    conn = psycopg.connect(
        dsn or dsn_from_env(), row_factory=dict_row, options=options, connect_timeout=5
    )
    return conn


def ensure_schema(conn: psycopg.Connection, ddl: str) -> None:
    """Chạy DDL (nhiều câu) idempotent rồi commit."""
    with conn.cursor() as cur:
        cur.execute(ddl)
    conn.commit()
