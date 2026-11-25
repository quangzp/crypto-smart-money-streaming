"""Kho phục vụ (Postgres) — nơi `provisional` (Real-time) và `final` (Batching) gặp nhau.

Ba bảng cùng cột với gold Delta (``smbatch.rules.schema``) + ``updated_at``:
``alerts`` (khóa ``alert_id``), ``netflow`` (``entity_key, window_start_ts``),
``netflow_by_token`` (``entity_key, token_symbol, window_start_ts``).

**Cấm hạ cấp:** ``provisional`` chỉ được ghi đè ``provisional`` — dòng đã ``final`` hay
``retracted`` (do batch chốt) không bị luồng Real-time ghi muộn hơn phá, ở chính câu
``ON CONFLICT … WHERE`` (AD8 cập nhật, T3.3c). Hai trạng thái của batch ghi đè nhau tự do
(đối soát lại: ``final ⇄ retracted``). Cột trong DDL khớp ``rules.schema`` (test giữ cho không
lệch).

``alerts.provisional_severity`` (T3.3c, ngoài gold): severity của bản ``provisional`` cuối cùng,
giữ lại khi batch ghi đè — null ⇔ luồng Real-time chưa từng phát alert đó. Là nền của
reliability % (``batch.gold.reconcile``); kết quả mỗi lượt đối soát nằm ở ``reconcile_runs``.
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
    retract_reason    TEXT,
    label_version     BIGINT           NOT NULL,
    provisional_severity TEXT,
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
    retract_reason   TEXT,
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
    retract_reason   TEXT,
    updated_at       TIMESTAMPTZ      NOT NULL DEFAULT now(),
    PRIMARY KEY (entity_key, token_symbol, window_start_ts)
);

-- nâng cấp bảng tạo trước T3.3c
ALTER TABLE alerts ADD COLUMN IF NOT EXISTS retract_reason TEXT;
ALTER TABLE alerts ADD COLUMN IF NOT EXISTS provisional_severity TEXT;
ALTER TABLE netflow ADD COLUMN IF NOT EXISTS retract_reason TEXT;
ALTER TABLE netflow_by_token ADD COLUMN IF NOT EXISTS retract_reason TEXT;

CREATE TABLE IF NOT EXISTS reconcile_runs (
    run_id                  BIGSERIAL PRIMARY KEY,
    through_ts              BIGINT           NOT NULL,
    retracted_alerts        BIGINT           NOT NULL,
    retracted_windows       BIGINT           NOT NULL,
    provisional_reconciled  BIGINT           NOT NULL,
    provisional_kept        BIGINT           NOT NULL,
    provisional_changed     BIGINT           NOT NULL,
    provisional_retracted   BIGINT           NOT NULL,
    provisional_pending     BIGINT           NOT NULL,
    final_since_stream      BIGINT           NOT NULL,
    final_with_provisional  BIGINT           NOT NULL,
    reliability_pct         DOUBLE PRECISION,
    recall_pct              DOUBLE PRECISION,
    created_at              TIMESTAMPTZ      NOT NULL DEFAULT now()
);
"""


@dataclass(frozen=True)
class Table:
    name: str
    columns: tuple[str, ...]  # theo thứ tự gold Delta (không gồm updated_at)
    key: tuple[str, ...]
    track_provisional: bool = False  # giữ severity bản provisional (chỉ alerts)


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
        "retract_reason",
        "label_version",
    ),
    ("alert_id",),
    track_provisional=True,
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
    "retract_reason",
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
    không đụng dòng nào. ``track_provisional``: ``provisional_severity`` lấy severity của bản
    ``provisional`` mới gửi, hoặc của dòng ``provisional`` sắp bị batch ghi đè, hoặc giữ nguyên.
    """
    t = table.name
    cols = ", ".join(table.columns)
    key = ", ".join(table.key)
    updates = ", ".join(f"{c} = EXCLUDED.{c}" for c in table.columns if c not in table.key)
    differs = " OR ".join(
        f"{t}.{c} IS DISTINCT FROM EXCLUDED.{c}" for c in table.columns if c not in table.key
    )
    insert_cols, select_cols = cols, cols
    if table.track_provisional:
        insert_cols += ", provisional_severity"
        select_cols += ", CASE WHEN signal_state = 'provisional' THEN severity END"
        updates += (
            ", provisional_severity = COALESCE(EXCLUDED.provisional_severity,"
            f" CASE WHEN {t}.signal_state = 'provisional' THEN {t}.severity END,"
            f" {t}.provisional_severity)"
        )
    return f"""
        INSERT INTO {t} ({insert_cols})
        SELECT {select_cols} FROM _stage
        ON CONFLICT ({key}) DO UPDATE SET {updates}, updated_at = now()
        WHERE ({t}.signal_state = 'provisional' OR EXCLUDED.signal_state <> 'provisional')
          AND ({differs})
    """


def upsert_rows(conn, table: Table, rows: Iterable[Sequence], *, commit: bool = True) -> int:
    """Upsert các dòng (tuple theo ``table.columns``) — COPY vào bảng tạm rồi merge.

    Trả về số dòng gửi lên (không phải số dòng bị đổi). ``commit=False``: để người gọi gộp nhiều
    bảng vào **một** transaction (publish gold nhất quán, D5); bảng tạm bị xoá ngay sau merge.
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
        cur.execute("DROP TABLE _stage")
    if commit:
        conn.commit()
    return sent
