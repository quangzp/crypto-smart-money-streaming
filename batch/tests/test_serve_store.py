"""Kho phục vụ Postgres: cột khớp gold, upsert idempotent, cấm hạ cấp (``provisional`` không ghi
đè ``final``/``retracted``), giữ severity bản provisional, publish gold Delta → Postgres. Dùng
fixture ``pg`` (skip khi không có Postgres)."""

from __future__ import annotations

from decimal import Decimal

import pyarrow as pa
import pytest
from deltalake import write_deltalake

from smplatform.batch.gold.publish import publish_gold
from smplatform.rules.schema import (
    G_ALERTS_SCHEMA,
    G_NETFLOW_BY_TOKEN_SCHEMA,
    G_NETFLOW_SCHEMA,
)
from smplatform.serve.store import (
    ALERTS,
    NETFLOW,
    NETFLOW_BY_TOKEN,
    ensure_store,
    upsert_rows,
)


def test_store_columns_match_gold_schemas() -> None:
    """DDL/cột phục vụ không được lệch gold (giữ cho publish chọn đúng cột)."""
    assert ALERTS.columns == tuple(f.name for f in G_ALERTS_SCHEMA.fields)
    assert NETFLOW.columns == tuple(f.name for f in G_NETFLOW_SCHEMA.fields)
    assert NETFLOW_BY_TOKEN.columns == tuple(f.name for f in G_NETFLOW_BY_TOKEN_SCHEMA.fields)


def _alert(
    alert_id: str = "0xaa:0",
    state: str = "final",
    severity: str = "CRITICAL",
    reason: str | None = None,
) -> dict:
    return {
        "alert_id": alert_id,
        "tx_hash": alert_id.split(":")[0],
        "log_index": 0,
        "block_time": 1_791_874_259,
        "date": "2026-10-13",
        "from_address": "0x" + "11" * 20,
        "from_entity_key": "Jump Trading",
        "from_entity_name": "Jump Trading",
        "from_entity_type": "FUND_MM",
        "to_address": "0x" + "22" * 20,
        "to_entity_key": "Binance",
        "to_entity_name": "Binance 14",
        "to_entity_type": "CEX",
        "token_symbol": "USDT",
        "amount": Decimal("5000000.000000000000000000"),
        "amount_raw": "5000000000000",
        "price_usd": 1.0,
        "value_usd": 5_000_000.0,
        "threshold_usd": 1_000_000.0,
        "severity": severity,
        "z_score": None,
        "detection_rule": "static_threshold",
        "signal_state": state,
        "retract_reason": reason,
        "label_version": 1,
    }


def _tuple(row: dict) -> tuple:
    return tuple(row[c] for c in ALERTS.columns)


def _fetch(pg, alert_id: str) -> dict:
    with pg.cursor() as cur:
        cur.execute("SELECT * FROM alerts WHERE alert_id = %s", (alert_id,))
        return cur.fetchone()


def test_upsert_is_idempotent_and_does_not_touch_unchanged_rows(pg) -> None:
    ensure_store(pg)
    ensure_store(pg)  # DDL idempotent
    upsert_rows(pg, ALERTS, [_tuple(_alert())])
    first = _fetch(pg, "0xaa:0")
    assert first["signal_state"] == "final" and first["z_score"] is None
    upsert_rows(pg, ALERTS, [_tuple(_alert())])
    again = _fetch(pg, "0xaa:0")
    assert again == first, "publish lại cùng kết quả ⇒ không đổi gì (kể cả updated_at)"


def test_provisional_is_upgraded_to_final(pg) -> None:
    ensure_store(pg)
    upsert_rows(pg, ALERTS, [_tuple(_alert(state="provisional", severity="HIGH"))])
    assert _fetch(pg, "0xaa:0")["signal_state"] == "provisional"
    upsert_rows(pg, ALERTS, [_tuple(_alert(state="final", severity="CRITICAL"))])
    row = _fetch(pg, "0xaa:0")
    assert (row["signal_state"], row["severity"]) == ("final", "CRITICAL")


def test_final_is_never_downgraded_by_provisional(pg) -> None:
    ensure_store(pg)
    upsert_rows(pg, ALERTS, [_tuple(_alert(state="final", severity="CRITICAL"))])
    upsert_rows(pg, ALERTS, [_tuple(_alert(state="provisional", severity="HIGH"))])
    row = _fetch(pg, "0xaa:0")
    assert (row["signal_state"], row["severity"]) == ("final", "CRITICAL")


def test_final_can_be_recomputed_by_a_newer_final(pg) -> None:
    ensure_store(pg)
    upsert_rows(pg, ALERTS, [_tuple(_alert(state="final", severity="HIGH"))])
    upsert_rows(pg, ALERTS, [_tuple(_alert(state="final", severity="CRITICAL"))])
    assert _fetch(pg, "0xaa:0")["severity"] == "CRITICAL", "đối soát lại được phép sửa giá trị"


def test_provisional_never_overwrites_retracted(pg) -> None:
    ensure_store(pg)
    upsert_rows(pg, ALERTS, [_tuple(_alert(state="retracted", reason="below_threshold"))])
    upsert_rows(pg, ALERTS, [_tuple(_alert(state="provisional"))])
    row = _fetch(pg, "0xaa:0")
    assert (row["signal_state"], row["retract_reason"]) == ("retracted", "below_threshold")


def test_batch_states_overwrite_each_other(pg) -> None:
    """Đối soát lại: final → retracted (rút) rồi retracted → final (xuất hiện lại)."""
    ensure_store(pg)
    upsert_rows(pg, ALERTS, [_tuple(_alert(state="final"))])
    upsert_rows(pg, ALERTS, [_tuple(_alert(state="retracted", reason="label_changed"))])
    assert _fetch(pg, "0xaa:0")["signal_state"] == "retracted"
    upsert_rows(pg, ALERTS, [_tuple(_alert(state="final"))])
    row = _fetch(pg, "0xaa:0")
    assert (row["signal_state"], row["retract_reason"]) == ("final", None)


def test_provisional_severity_survives_batch_overwrite(pg) -> None:
    ensure_store(pg)
    upsert_rows(pg, ALERTS, [_tuple(_alert(state="provisional", severity="CRITICAL"))])
    upsert_rows(pg, ALERTS, [_tuple(_alert(state="provisional", severity="HIGH"))])
    assert _fetch(pg, "0xaa:0")["provisional_severity"] == "HIGH", "lấy bản provisional mới nhất"
    upsert_rows(pg, ALERTS, [_tuple(_alert(state="final", severity="CRITICAL"))])
    upsert_rows(pg, ALERTS, [_tuple(_alert(state="retracted", reason="price_revised"))])
    row = _fetch(pg, "0xaa:0")
    assert (row["signal_state"], row["provisional_severity"]) == ("retracted", "HIGH")
    upsert_rows(pg, ALERTS, [_tuple(_alert("0xbb:1", state="final"))])
    assert _fetch(pg, "0xbb:1")["provisional_severity"] is None, "chưa từng có provisional"


def test_store_upgrades_tables_created_before_t33c(pg) -> None:
    """Bảng ``alerts`` cũ (chưa có cột T3.3c) được ``ensure_store`` thêm cột tại chỗ."""
    with pg.cursor() as cur:
        cur.execute(
            "CREATE TABLE alerts (alert_id TEXT PRIMARY KEY, block_time BIGINT, severity TEXT)"
        )
    pg.commit()
    ensure_store(pg)
    with pg.cursor() as cur:
        cur.execute(
            "SELECT column_name FROM information_schema.columns"
            " WHERE table_schema = current_schema() AND table_name = 'alerts'"
        )
        columns = {r["column_name"] for r in cur.fetchall()}
    assert {"retract_reason", "provisional_severity"} <= columns


def _gold_tables(base) -> str:
    """Ghi 3 bảng gold Delta nhỏ bằng delta-rs (đủ kiểu: decimal, null, int64, double)."""
    alert = _alert()
    alerts = pa.Table.from_pylist(
        [alert, _alert("0xbb:1", severity="HIGH")],
        schema=pa.schema(
            [
                (c, pa.decimal128(38, 18))
                if c == "amount"
                else (c, pa.float64())
                if c in ("price_usd", "value_usd", "threshold_usd", "z_score")
                else (c, pa.int64())
                if c in ("log_index", "block_time", "label_version")
                else (c, pa.string())
                for c in ALERTS.columns
            ]
        ),
    )
    flow = {
        "entity_key": "Jump Trading",
        "entity_type": "FUND_MM",
        "window_start_ts": 1_791_874_200,
        "window_minutes": 10,
        "inflow_usd": 2_000_000.0,
        "outflow_usd": 500_000.0,
        "netflow_usd": 1_500_000.0,
        "tx_in_count": 1,
        "tx_out_count": 1,
        "signal_state": "final",
        "retract_reason": None,
    }
    ints = ("window_start_ts", "window_minutes", "tx_in_count", "tx_out_count")
    floats = ("inflow_usd", "outflow_usd", "netflow_usd")

    def schema(columns):
        return pa.schema(
            [
                (c, pa.int64() if c in ints else pa.float64() if c in floats else pa.string())
                for c in columns
            ]
        )

    netflow = pa.Table.from_pylist([flow], schema=schema(NETFLOW.columns))
    by_token = pa.Table.from_pylist(
        [{**flow, "token_symbol": "USDT"}], schema=schema(NETFLOW_BY_TOKEN.columns)
    )
    gold = str(base / "gold")
    write_deltalake(f"{gold}/alerts", alerts)
    write_deltalake(f"{gold}/netflow", netflow)
    write_deltalake(f"{gold}/netflow_by_token", by_token)
    return gold


def test_publish_gold_delta_to_postgres_twice(pg, tmp_path) -> None:
    gold = _gold_tables(tmp_path)
    sent = publish_gold(pg, gold)
    assert sent == {"alerts": 2, "netflow": 1, "netflow_by_token": 1}
    with pg.cursor() as cur:
        cur.execute("SELECT alert_id, signal_state, amount, z_score FROM alerts ORDER BY alert_id")
        rows = cur.fetchall()
        assert [r["alert_id"] for r in rows] == ["0xaa:0", "0xbb:1"]
        assert {r["signal_state"] for r in rows} == {"final"}
        assert rows[0]["amount"] == Decimal("5000000") and rows[0]["z_score"] is None
        cur.execute("SELECT netflow_usd, tx_in_count FROM netflow")
        assert cur.fetchone() == {"netflow_usd": 1_500_000.0, "tx_in_count": 1}
        cur.execute("SELECT token_symbol FROM netflow_by_token")
        assert cur.fetchone() == {"token_symbol": "USDT"}
        cur.execute("SELECT alert_id, updated_at FROM alerts ORDER BY alert_id")
        before = cur.fetchall()
    publish_gold(pg, gold)
    with pg.cursor() as cur:
        cur.execute("SELECT alert_id, updated_at FROM alerts ORDER BY alert_id")
        assert cur.fetchall() == before
        cur.execute("SELECT count(*) AS n FROM alerts")
        assert cur.fetchone()["n"] == 2


def test_publish_skips_missing_gold_tables(pg, tmp_path) -> None:
    sent = publish_gold(pg, str(tmp_path / "no-gold-yet"))
    assert sent == {"alerts": 0, "netflow": 0, "netflow_by_token": 0}


@pytest.mark.parametrize("table", [ALERTS, NETFLOW, NETFLOW_BY_TOKEN])
def test_upsert_sql_guards_downgrade(table) -> None:
    from smplatform.serve.store import upsert_sql

    sql = upsert_sql(table)
    assert "signal_state = 'provisional' OR EXCLUDED.signal_state <> 'provisional'" in sql
