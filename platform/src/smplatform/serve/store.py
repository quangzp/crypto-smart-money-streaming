"""Kho phục vụ (Postgres) — nơi `provisional` (đường nhanh) và `final` (đường chính xác) gặp nhau.

Ba bảng cùng cột với gold Delta (``smplatform.rules.schema``) + ``updated_at``:
``alerts`` (khóa ``alert_id``), ``netflow`` (``entity_key, window_start_ts``),
``netflow_by_token`` (``entity_key, token_symbol, window_start_ts``).

**Cấm hạ cấp:** ghi đè một dòng ``final`` bằng ``provisional`` bị từ chối ở chính câu
``ON CONFLICT … WHERE`` — đường nhanh ghi muộn hơn batch cũng không phá được kết quả đã
chốt (AD8 cập nhật, T3.3c). Cột trong DDL khớp ``rules.schema`` (test giữ cho không lệch).
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass

DDL = """
CREATE TABLE IF NOT EXISTS alerts (
    alert_id          TEXT PRIMARY KEY,
    tx_hash           TEXT             NOT NULL,
    log_index         BIGINT           NOT NULL,
    block_time        BIGINT           NOT NULL,
    date              TEXT             NOT NULL,
    from_address      TEXT             NOT NULL,
    from_entity_key   TEXT             NOT NULL,
    from_entity_name  TEXT             NOT NULL,
    from_entity_type  TEXT             NOT NULL,
    to_address        TEXT             NOT NULL,
    to_entity_key     TEXT             NOT NULL,
    to_entity_name    TEXT             NOT NULL,
    to_entity_type    TEXT             NOT NULL,
    token_symbol      TEXT             NOT NULL,
    amount            NUMERIC(38, 18)  NOT NULL,
    amount_raw        TEXT             NOT NULL,
    price_usd         DOUBLE PRECISION NOT NULL,
    value_usd         DOUBLE PRECISION NOT NULL,
    threshold_usd     DOUBLE PRECISION NOT NULL,
    severity          TEXT             NOT NULL,
    z_score           DOUBLE PRECISION,
    detection_rule    TEXT             NOT NULL,
    signal_state      TEXT             NOT NULL,
    label_version     BIGINT           NOT NULL,
    updated_at        TIMESTAMPTZ      NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS alerts_block_time_idx ON alerts (block_time DESC);

CREATE TABLE IF NOT EXISTS netflow (
    entity_key       TEXT             NOT NULL,
    entity_type      TEXT             NOT NULL,
    window_start_ts  BIGINT           NOT NULL,
    window_minutes   BIGINT           NOT NULL,
    inflow_usd       DOUBLE PRECISION NOT NULL,
    outflow_usd      DOUBLE PRECISION NOT NULL,
    netflow_usd      DOUBLE PRECISION NOT NULL,
    tx_in_count      BIGINT           NOT NULL,
    tx_out_count     BIGINT           NOT NULL,
    signal_state     TEXT             NOT NULL,
    updated_at       TIMESTAMPTZ      NOT NULL DEFAULT now(),
    PRIMARY KEY (entity_key, window_start_ts)
);

CREATE TABLE IF NOT EXISTS netflow_by_token (
    entity_key       TEXT             NOT NULL,
    entity_type      TEXT             NOT NULL,
    token_symbol     TEXT             NOT NULL,
    window_start_ts  BIGINT           NOT NULL,
    window_minutes   BIGINT           NOT NULL,
    inflow_usd       DOUBLE PRECISION NOT NULL,
    outflow_usd      DOUBLE PRECISION NOT NULL,
    netflow_usd      DOUBLE PRECISION NOT NULL,
    tx_in_count      BIGINT           NOT NULL,
    tx_out_count     BIGINT           NOT NULL,
    signal_state     TEXT             NOT NULL,
    updated_at       TIMESTAMPTZ      NOT NULL DEFAULT now(),
    PRIMARY KEY (entity_key, token_symbol, window_start_ts)
);
"""


@dataclass(frozen=True)
class Table:
    name: str
    columns: tuple[str, ...]  # theo thứ tự gold Delta (không gồm updated_at)
    key: tuple[str, ...]


ALERTS = Table(
    "alerts",
    (
        "alert_id",
        "tx_hash",
        "log_index",
        "block_time",
        "date",
        "from_address",
        "from_entity_key",
        "from_entity_name",
        "from_entity_type",
        "to_address",
        "to_entity_key",
        "to_entity_name",
        "to_entity_type",
        "token_symbol",
        "amount",
        "amount_raw",
        "price_usd",
        "value_usd",
        "threshold_usd",
        "severity",
        "z_score",
        "detection_rule",
        "signal_state",
        "label_version",
    ),
    ("alert_id",),
)
_NETFLOW_VALUES = (
    "window_start_ts",
    "window_minutes",
    "inflow_usd",
    "outflow_usd",
    "netflow_usd",
    "tx_in_count",
    "tx_out_count",
    "signal_state",
)
NETFLOW = Table(
    "netflow",
    ("entity_key", "entity_type", *_NETFLOW_VALUES),
    ("entity_key", "window_start_ts"),
)
NETFLOW_BY_TOKEN = Table(
    "netflow_by_token",
    ("entity_key", "entity_type", "token_symbol", *_NETFLOW_VALUES),
    ("entity_key", "token_symbol", "window_start_ts"),
)
TABLES = (ALERTS, NETFLOW, NETFLOW_BY_TOKEN)


def ensure_store(conn) -> None:
    """Tạo bảng phục vụ nếu chưa có (idempotent)."""
    with conn.cursor() as cur:
        cur.execute(DDL)
    conn.commit()


def upsert_sql(table: Table) -> str:
    """``INSERT … SELECT … ON CONFLICT DO UPDATE`` từ bảng tạm ``_stage``, cấm hạ cấp.

    Chỉ ghi (và đổi ``updated_at``) khi dữ liệu thật sự khác — publish lại cùng kết quả
    không đụng dòng nào.
    """
    cols = ", ".join(table.columns)
    key = ", ".join(table.key)
    updates = ", ".join(f"{c} = EXCLUDED.{c}" for c in table.columns if c not in table.key)
    differs = " OR ".join(
        f"{table.name}.{c} IS DISTINCT FROM EXCLUDED.{c}"
        for c in table.columns
        if c not in table.key
    )
    return f"""
        INSERT INTO {table.name} ({cols})
        SELECT {cols} FROM _stage
        ON CONFLICT ({key}) DO UPDATE SET {updates}, updated_at = now()
        WHERE ({table.name}.signal_state <> 'final' OR EXCLUDED.signal_state = 'final')
          AND ({differs})
    """


def upsert_rows(conn, table: Table, rows: Iterable[Sequence]) -> int:
    """Upsert các dòng (tuple theo ``table.columns``) — COPY vào bảng tạm rồi merge.

    Trả về số dòng gửi lên (không phải số dòng bị đổi). Tự commit.
    """
    cols = ", ".join(table.columns)
    sent = 0
    with conn.cursor() as cur:
        cur.execute(
            f"CREATE TEMP TABLE _stage (LIKE {table.name} INCLUDING DEFAULTS) ON COMMIT DROP"
        )
        with cur.copy(f"COPY _stage ({cols}) FROM STDIN") as copy:
            for row in rows:
                copy.write_row(row)
                sent += 1
        cur.execute(upsert_sql(table))
    conn.commit()
    return sent
