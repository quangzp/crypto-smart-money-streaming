"""T3.3c: đối soát provisional ↔ final/retracted ở kho phục vụ + reliability %.

Luồng Real-time chưa có (làm ở nhánh khác) ⇒ dòng ``provisional`` được **giả lập** bằng chính
``upsert_rows`` mà job stream sẽ dùng. Publish được giả lập bằng ``upsert_rows`` dòng
``final``/``retracted``. Silver = bảng Delta nhỏ (delta-rs) chỉ có ``dedup_key`` + ``block_time``.
Dùng fixture ``pg`` (skip khi không có Postgres).
"""

from __future__ import annotations

from decimal import Decimal

import pyarrow as pa
from deltalake import write_deltalake

from smplatform.batch.gold.reconcile import reconcile, silver_through_ts
from smplatform.serve.store import ALERTS, NETFLOW, ensure_store, upsert_rows

THROUGH = 1_000
WINDOW = 600


def _alert(alert_id: str, state: str, severity: str = "CRITICAL", block_time: int = 500) -> tuple:
    row = {
        "alert_id": alert_id,
        "tx_hash": alert_id.split(":")[0],
        "log_index": 0,
        "block_time": block_time,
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
        "amount": Decimal("5000000"),
        "amount_raw": "5000000000000",
        "price_usd": 1.0,
        "value_usd": 5_000_000.0,
        "threshold_usd": 1_000_000.0,
        "severity": severity,
        "z_score": None,
        "detection_rule": "static_threshold",
        "signal_state": state,
        "retract_reason": None,
        "label_version": 1,
    }
    return tuple(row[c] for c in ALERTS.columns)


def _window(start: int, state: str) -> tuple:
    row = {
        "entity_key": "Jump Trading",
        "entity_type": "FUND_MM",
        "window_start_ts": start,
        "window_minutes": 10,
        "inflow_usd": 0.0,
        "outflow_usd": 5_000_000.0,
        "netflow_usd": -5_000_000.0,
        "tx_in_count": 0,
        "tx_out_count": 1,
        "signal_state": state,
        "retract_reason": None,
    }
    return tuple(row[c] for c in NETFLOW.columns)


def _silver(tmp_path) -> str:
    """Silver đã chốt tới THROUGH: có giao dịch của A, B, C, F, G — không có D."""
    uri = str(tmp_path / "silver")
    keys = ["0xa:0", "0xb:0", "0xc:0", "0xf:0", "0xg:0"]
    write_deltalake(
        uri,
        pa.table(
            {"dedup_key": keys, "block_time": pa.array([500, 600, 900, 800, THROUGH], pa.int64())}
        ),
    )
    return uri


def _seed(pg) -> None:
    ensure_store(pg)
    # luồng Real-time (giả lập): A..E provisional
    upsert_rows(
        pg,
        ALERTS,
        [
            _alert("0xa:0", "provisional", "CRITICAL", 500),
            _alert("0xb:0", "provisional", "CRITICAL", 600),
            _alert("0xc:0", "provisional", "HIGH", 900),
            _alert("0xd:0", "provisional", "HIGH", 950),
            _alert("0xe:0", "provisional", "HIGH", 1_100),  # sau THROUGH: chưa chốt
        ],
    )
    upsert_rows(pg, NETFLOW, [_window(s, "provisional") for s in (200, 300, 500)])
    # publish gold (giả lập): A giữ severity, B đổi severity, F/G chỉ có ở batch
    upsert_rows(
        pg,
        ALERTS,
        [
            _alert("0xa:0", "final", "CRITICAL", 500),
            _alert("0xb:0", "final", "HIGH", 600),
            _alert("0xf:0", "final", "HIGH", 800),
            _alert("0xg:0", "final", "HIGH", 100),  # trước khi luồng Real-time chạy
        ],
    )
    upsert_rows(pg, NETFLOW, [_window(200, "final")])


def _states(pg, sql: str) -> dict:
    with pg.cursor() as cur:
        cur.execute(sql)
        return {r["k"]: (r["signal_state"], r["retract_reason"]) for r in cur.fetchall()}


def test_silver_through_ts_is_max_block_time(tmp_path) -> None:
    assert silver_through_ts(_silver(tmp_path)) == THROUGH


def test_reconcile_retracts_orphans_and_reports_reliability(pg, tmp_path) -> None:
    _seed(pg)
    stats = reconcile(pg, _silver(tmp_path), WINDOW)
    assert stats.through_ts == THROUGH
    alerts = _states(pg, "SELECT alert_id AS k, signal_state, retract_reason FROM alerts")
    assert alerts == {
        "0xa:0": ("final", None),
        "0xb:0": ("final", None),
        "0xc:0": ("retracted", "rule_not_met"),  # có trong silver, batch không bắn
        "0xd:0": ("retracted", "source_missing"),  # websocket thấy, dữ liệu đã chốt không có
        "0xe:0": ("provisional", None),  # chưa chốt tới
        "0xf:0": ("final", None),
        "0xg:0": ("final", None),
    }
    windows = _states(pg, "SELECT window_start_ts AS k, signal_state, retract_reason FROM netflow")
    assert windows == {
        200: ("final", None),
        300: ("retracted", "no_transactions"),  # 300 + 600 ≤ 1000: cửa sổ đã đóng
        500: ("provisional", None),  # 500 + 600 > 1000: chưa đóng
    }
    assert (stats.retracted_alerts, stats.retracted_windows) == (2, 1)
    # A, B, C, D đã đối soát; chỉ A giữ nguyên ⇒ 1/4
    assert (stats.provisional_reconciled, stats.provisional_kept) == (4, 1)
    assert (stats.provisional_changed, stats.provisional_retracted) == (1, 2)
    assert stats.provisional_pending == 1
    assert stats.reliability_pct == 25.0
    # final kể từ provisional đầu tiên (block_time 500): A, B, F — có provisional: A, B
    assert (stats.final_since_stream, stats.final_with_provisional) == (3, 2)
    assert stats.recall_pct == 66.67


def test_reconcile_is_idempotent_and_logs_each_run(pg, tmp_path) -> None:
    _seed(pg)
    silver = _silver(tmp_path)
    first = reconcile(pg, silver, WINDOW)
    with pg.cursor() as cur:
        cur.execute("SELECT alert_id, updated_at FROM alerts ORDER BY alert_id")
        before = cur.fetchall()
    second = reconcile(pg, silver, WINDOW)
    assert (second.retracted_alerts, second.retracted_windows) == (0, 0)
    assert (second.reliability_pct, second.recall_pct) == (first.reliability_pct, first.recall_pct)
    with pg.cursor() as cur:
        cur.execute("SELECT alert_id, updated_at FROM alerts ORDER BY alert_id")
        assert cur.fetchall() == before, "lượt lại không đụng dòng nào"
        cur.execute("SELECT reliability_pct, recall_pct FROM reconcile_runs ORDER BY run_id")
        assert cur.fetchall() == [{"reliability_pct": 25.0, "recall_pct": 66.67}] * 2


def test_late_provisional_does_not_overwrite_reconciled_rows(pg, tmp_path) -> None:
    """AC: stream ghi sau batch không đè ``final`` (cũng không đè ``retracted``)."""
    _seed(pg)
    reconcile(pg, _silver(tmp_path), WINDOW)
    upsert_rows(
        pg,
        ALERTS,
        [_alert("0xa:0", "provisional", "HIGH", 500), _alert("0xc:0", "provisional", "HIGH", 900)],
    )
    upsert_rows(pg, NETFLOW, [_window(200, "provisional"), _window(300, "provisional")])
    alerts = _states(
        pg,
        "SELECT alert_id AS k, signal_state, retract_reason FROM alerts"
        " WHERE alert_id IN ('0xa:0', '0xc:0')",
    )
    assert alerts == {"0xa:0": ("final", None), "0xc:0": ("retracted", "rule_not_met")}
    windows = _states(
        pg,
        "SELECT window_start_ts AS k, signal_state, retract_reason FROM netflow"
        " WHERE window_start_ts IN (200, 300)",
    )
    assert windows == {200: ("final", None), 300: ("retracted", "no_transactions")}


def test_retracted_orphan_returns_to_final_when_batch_catches_up(pg, tmp_path) -> None:
    """Gold tính sau khi silver đã có thêm dữ liệu ⇒ provisional bị rút oan được publish sửa."""
    _seed(pg)
    silver = _silver(tmp_path)
    reconcile(pg, silver, WINDOW)
    upsert_rows(pg, ALERTS, [_alert("0xc:0", "final", "HIGH", 900)])
    stats = reconcile(pg, silver, WINDOW)
    with pg.cursor() as cur:
        cur.execute(
            "SELECT signal_state, provisional_severity FROM alerts WHERE alert_id = '0xc:0'"
        )
        assert cur.fetchone() == {"signal_state": "final", "provisional_severity": "HIGH"}
    assert (stats.provisional_kept, stats.provisional_retracted) == (2, 1)
    assert stats.reliability_pct == 50.0


def test_reconcile_without_any_provisional(pg, tmp_path) -> None:
    """Chưa có luồng Real-time: không rút gì, reliability/recall không xác định (None)."""
    ensure_store(pg)
    upsert_rows(pg, ALERTS, [_alert("0xf:0", "final", "HIGH", 800)])
    stats = reconcile(pg, _silver(tmp_path), WINDOW)
    assert (stats.retracted_alerts, stats.provisional_reconciled) == (0, 0)
    assert (stats.reliability_pct, stats.recall_pct) == (None, None)
