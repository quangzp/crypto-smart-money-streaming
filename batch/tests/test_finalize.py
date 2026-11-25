"""Lambda D1: luồng Batching chốt alert vào kho phục vụ Cassandra (``alerts_final``).

Kho Cassandra được thay bằng ``MemoryServingStore`` (cùng giao diện, cùng ngữ nghĩa upsert theo
khóa) — kiểm logic chốt, dấu commit watermark, idempotent và bộ kiểm I4/I5 trên kho mới.
"""

from __future__ import annotations

import datetime as dt
from decimal import Decimal

import pyarrow as pa
import pytest
from deltalake import write_deltalake

from smbatch.gold.finalize import GOLD_ALERT_COLUMNS, finalize, plan_finalization
from smbatch.serve.cassandra import MemoryServingStore, alert_id
from smbatch.verify.cli import LakePaths, run_checks
from smbatch.verify.invariants import FAIL, PASS

T0 = 1_760_000_000  # 2025-10-09 UTC
DAY = dt.datetime.fromtimestamp(T0, dt.UTC).date().isoformat()
THROUGH = T0 + 3_000


def _gold(tx: str, state: str = "final", severity: str = "CRITICAL", ts: int = T0) -> dict:
    return {
        "alert_id": f"{tx}:0",
        "tx_hash": tx,
        "log_index": 0,
        "block_time": ts,
        "date": DAY,
        "from_address": "0x" + "11" * 20,
        "from_entity_key": "Jump Trading",
        "to_address": "0x" + "22" * 20,
        "to_entity_key": "Binance",
        "token_symbol": "USDT",
        "amount": Decimal("5000000"),
        "value_usd": 5_000_000.0,
        "severity": severity,
        "detection_rule": "static_threshold",
        "signal_state": state,
        "retract_reason": None if state == "final" else "below_threshold",
    }


def _prov(tx: str, severity: str = "CRITICAL", ts: int = T0) -> dict:
    return {
        "day": dt.datetime.fromtimestamp(ts, dt.UTC).date().isoformat(),
        "ts": ts,
        "tx_hash": tx,
        "log_index": 0,
        "token": "USDT",
        "from_address": "0x" + "11" * 20,
        "from_entity": "Jump Trading",
        "to_address": "0x" + "22" * 20,
        "to_entity": "Binance",
        "amount": 5_000_000.0,
        "value_usd": 5_000_000.0,
        "severity": severity,
    }


def _scenario() -> tuple[list[dict], list[dict]]:
    gold = [
        _gold("0xkept"),  # Real-time báo đúng
        _gold("0xchanged", severity="HIGH"),  # Real-time báo CRITICAL, batch HIGH
        _gold("0xgoldretract", state="retracted"),  # batch tự rút lại
        _gold("0xmissed", ts=T0 + 100),  # Real-time bỏ lỡ
    ]
    provisional = [
        _prov("0xkept"),
        _prov("0xchanged"),
        _prov("0xgoldretract"),
        _prov("0xorphan_in_silver", ts=T0 + 10),  # có giao dịch, rule không bắn
        _prov("0xorphan_gone", ts=T0 + 20),  # giao dịch không có trong silver
        _prov("0xlater", ts=THROUGH + 60),  # sau through_ts ⇒ chưa chốt
    ]
    return gold, provisional


def test_plan_finalization_states_reasons_and_stats() -> None:
    gold, provisional = _scenario()
    rows, stats = plan_finalization(gold, provisional, {"0xorphan_in_silver:0"}, THROUGH, "r1", 1)
    by_id = {alert_id(r): r for r in rows}
    assert set(by_id) == {
        "0xkept:0",
        "0xchanged:0",
        "0xgoldretract:0",
        "0xmissed:0",
        "0xorphan_in_silver:0",
        "0xorphan_gone:0",
    }, "provisional sau through_ts không bị đụng tới"
    assert by_id["0xkept:0"]["signal_state"] == "final"
    assert by_id["0xchanged:0"]["provisional_severity"] == "CRITICAL"
    assert by_id["0xmissed:0"]["provisional_severity"] is None
    assert by_id["0xgoldretract:0"]["signal_state"] == "retracted"
    assert by_id["0xorphan_in_silver:0"]["retract_reason"] == "rule_not_met"
    assert by_id["0xorphan_gone:0"]["retract_reason"] == "source_missing"
    assert by_id["0xmissed:0"]["from_entity"] == "Jump Trading"

    assert (stats.provisional_kept, stats.provisional_changed) == (1, 1)
    assert stats.provisional_retracted == 3  # 1 batch tự rút + 2 mồ côi
    assert stats.provisional_reconciled == 5
    assert stats.provisional_pending == 1
    assert stats.reliability_pct == 20.0  # 1 giữ nguyên / 5 đã đối soát
    assert (stats.final_with_provisional, stats.final_since_stream) == (2, 3)


def _write_lake(tmp_path, gold: list[dict]) -> LakePaths:
    paths = LakePaths(
        (tmp_path / "bronze").as_posix(),
        (tmp_path / "silver").as_posix(),
        (tmp_path / "quarantine").as_posix(),
        (tmp_path / "gold").as_posix(),
    )
    silver_keys = ["0xkept:0", "0xchanged:0", "0xmissed:0", "0xorphan_in_silver:0"]
    write_deltalake(
        paths.silver,
        pa.table(
            {
                "dedup_key": silver_keys,
                "block_time": pa.array([T0, T0, T0 + 100, THROUGH], pa.int64()),
            }
        ),
    )
    schema = pa.schema(
        [
            (c, pa.decimal128(38, 18))
            if c == "amount"
            else (c, pa.int64())
            if c in ("log_index", "block_time")
            else (c, pa.float64())
            if c == "value_usd"
            else (c, pa.string())
            for c in GOLD_ALERT_COLUMNS
        ]
    )
    write_deltalake(paths.gold_table("alerts"), pa.Table.from_pylist(gold, schema=schema))
    return paths


def test_finalize_converges_and_verify_passes(tmp_path) -> None:
    gold, provisional = _scenario()
    paths = _write_lake(tmp_path, gold)
    store = MemoryServingStore(provisional)

    before = {r.name: r for r in run_checks(paths, serving=store)}
    assert before["served_matches_gold"].status == FAIL, "chưa chốt ⇒ gold chưa lên kho phục vụ"
    assert before["converged"].status == FAIL

    stats = finalize(store, paths.gold, paths.silver, "run-1")
    assert store.watermark() == {"through_ts": THROUGH, "run_id": "run-1"}
    assert stats.retracted_alerts == 2

    after = {r.name: r for r in run_checks(paths, serving=store)}
    assert after["served_matches_gold"].status == PASS, after["served_matches_gold"].detail
    assert after["converged"].status == PASS, after["converged"].detail
    assert after["converged"].detail["not_yet_final"] == 1  # 0xlater

    snapshot = dict(store.final)
    finalize(store, paths.gold, paths.silver, "run-2")
    assert {k: {**v, "run_id": None, "finalized_at": None} for k, v in store.final.items()} == {
        k: {**v, "run_id": None, "finalized_at": None} for k, v in snapshot.items()
    }, "chạy lại ⇒ cùng nội dung (idempotent)"


class _CrashingStore(MemoryServingStore):
    def upsert_final(self, rows):
        super().upsert_final(rows[: len(rows) // 2])
        raise ConnectionError("Cassandra mất kết nối giữa chừng")


def test_crash_while_writing_keeps_watermark_then_rerun_converges(tmp_path) -> None:
    gold, provisional = _scenario()
    paths = _write_lake(tmp_path, gold)
    crashing = _CrashingStore(provisional)
    with pytest.raises(ConnectionError):
        finalize(crashing, paths.gold, paths.silver, "run-1")
    assert crashing.watermark() is None, "dấu commit không tiến khi ghi dở"
    assert 0 < len(crashing.final) < 6

    store = MemoryServingStore(provisional)
    store.final = dict(crashing.final)  # cùng kho, tiến trình mới
    finalize(store, paths.gold, paths.silver, "run-2")
    results = {r.name: r for r in run_checks(paths, serving=store)}
    assert results["served_matches_gold"].status == PASS
    assert results["converged"].status == PASS
    assert store.watermark()["run_id"] == "run-2"
