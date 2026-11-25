"""Chốt alert vào kho phục vụ Cassandra — điểm hội tụ Lambda (``tasks/fault-tolerance-plan.md`` D1).

Chạy sau ``smbatch.gold.job`` (và ``publish`` nếu dùng Postgres) mỗi chu kỳ batch:

1. Đọc gold ``alerts`` (``final`` / ``retracted``) ở snapshot của manifest gold (D5);
   ``through_ts`` = ``block_time`` lớn nhất của **silver mà gold đã đọc** (không phải silver hiện
   tại: dữ liệu về sau lúc gold chạy chưa được gold xét, không được rút lại).
2. Đọc ``provisional`` của luồng Real-time từ Cassandra ``alerts`` trong các ngày đã có dữ liệu.
3. ``provisional`` có ``ts ≤ through_ts`` mà gold không có ⇒ ``retracted``: ``source_missing``
   nếu giao dịch không có trong silver, ngược lại ``rule_not_met`` (như ``gold.reconcile``).
4. Upsert tất cả vào ``alerts_final`` (kèm ``provisional_severity``: Real-time đã báo gì).
5. **Sau cùng** mới tiến ``finalization_watermark`` — dấu commit. Chết ở bước 4 ⇒ mốc giữ
   nguyên, chạy lại ghi đè cùng nội dung (upsert theo khóa) ⇒ idempotent.

Không ghi gì vào ``alerts`` ⇒ không bao giờ hạ cấp bản Real-time; stream cũng không ghi
``alerts_final`` ⇒ không bao giờ hạ cấp bản đã chốt (I4 đúng theo cấu trúc).

Chạy:
    python -m smbatch.gold.finalize --gold-uri s3://lakehouse/lake/batch/gold \
        --silver-uri s3://lakehouse/lake/batch/silver/transfers

Cấu hình: ``GOLD_URI``, ``SILVER_URI``, ``CASSANDRA_HOSTS``, ``CASSANDRA_USER``,
``CASSANDRA_PASSWORD``, ``CASSANDRA_KEYSPACE``, ``POSTGRES_DSN`` (ghi ``reconcile_runs``),
``MINIO_*``.
"""

from __future__ import annotations

import argparse
import os
import sys
import time
from collections.abc import Sequence
from dataclasses import asdict

import pyarrow.compute as pc

from smbatch.envfile import load_env_file
from smbatch.gold import manifest
from smbatch.gold.reconcile import (
    DEFAULT_SILVER_URI,
    ReconcileStats,
    _pct,
    _present_in_silver,
    _silver,
)
from smbatch.serve.cassandra import ServingStore, alert_id, days_between

DEFAULT_GOLD_URI = "data/lake/batch/gold"  # = smbatch.gold.job (không import để khỏi kéo Spark)
GOLD_ALERT_COLUMNS = [
    "alert_id",
    "tx_hash",
    "log_index",
    "block_time",
    "date",
    "from_address",
    "from_entity_key",
    "to_address",
    "to_entity_key",
    "token_symbol",
    "amount",
    "value_usd",
    "severity",
    "detection_rule",
    "signal_state",
    "retract_reason",
]


def _from_gold(row: dict, provisional: dict | None, run_id: str, now: int) -> dict:
    return {
        "day": row["date"],
        "ts": int(row["block_time"]),
        "tx_hash": row["tx_hash"],
        "log_index": int(row["log_index"]),
        "token": row["token_symbol"],
        "from_address": row["from_address"],
        "from_entity": row["from_entity_key"],
        "to_address": row["to_address"],
        "to_entity": row["to_entity_key"],
        "amount": float(row["amount"]),
        "value_usd": float(row["value_usd"]),
        "severity": row["severity"],
        "signal_state": row["signal_state"],
        "retract_reason": row["retract_reason"],
        "detection_rule": row["detection_rule"],
        "provisional_severity": provisional["severity"] if provisional else None,
        "run_id": run_id,
        "finalized_at": now,
    }


def _retracted(provisional: dict, reason: str, run_id: str, now: int) -> dict:
    return {
        "day": str(provisional["day"]),
        "ts": int(provisional["ts"]),
        "tx_hash": provisional["tx_hash"],
        "log_index": int(provisional["log_index"]),
        "token": provisional.get("token"),
        "from_address": provisional.get("from_address"),
        "from_entity": provisional.get("from_entity"),
        "to_address": provisional.get("to_address"),
        "to_entity": provisional.get("to_entity"),
        "amount": provisional.get("amount"),
        "value_usd": provisional.get("value_usd"),
        "severity": provisional["severity"],
        "signal_state": "retracted",
        "retract_reason": reason,
        "detection_rule": None,
        "provisional_severity": provisional["severity"],
        "run_id": run_id,
        "finalized_at": now,
    }


def orphan_provisional(gold: Sequence[dict], provisional: Sequence[dict], through_ts: int) -> list:
    """``provisional`` đã nằm trong khoảng chốt mà gold không có ⇒ cần rút lại."""
    gold_ids = {g["alert_id"] for g in gold}
    return [p for p in provisional if p["ts"] <= through_ts and alert_id(p) not in gold_ids]


def plan_finalization(
    gold: Sequence[dict],
    provisional: Sequence[dict],
    present_in_silver: set[str],
    through_ts: int,
    run_id: str,
    now: int,
) -> tuple[list[dict], ReconcileStats]:
    """Logic thuần: dòng cần ghi vào ``alerts_final`` + thống kê đối soát (``reconcile_runs``)."""
    by_id = {alert_id(p): p for p in provisional}
    rows = [_from_gold(g, by_id.get(g["alert_id"]), run_id, now) for g in gold]
    orphans = orphan_provisional(gold, provisional, through_ts)
    for p in orphans:
        reason = "rule_not_met" if alert_id(p) in present_in_silver else "source_missing"
        rows.append(_retracted(p, reason, run_id, now))

    gold_by_id = {g["alert_id"]: g for g in gold}
    kept = changed = retracted = 0
    for aid, p in by_id.items():
        g = gold_by_id.get(aid)
        if g is None:
            continue
        if g["signal_state"] == "final":
            kept += g["severity"] == p["severity"]
            changed += g["severity"] != p["severity"]
        else:
            retracted += 1
    retracted += len(orphans)
    reconciled = kept + changed + retracted
    pending = sum(1 for aid, p in by_id.items() if aid not in gold_by_id and p["ts"] > through_ts)
    since = min((p["ts"] for p in provisional), default=None)
    finals = [g for g in gold if g["signal_state"] == "final"]
    final_since = [g for g in finals if since is not None and g["block_time"] >= since]
    with_provisional = sum(1 for g in finals if g["alert_id"] in by_id)
    stats = ReconcileStats(
        through_ts=through_ts,
        retracted_alerts=len(orphans),
        retracted_windows=0,
        provisional_reconciled=reconciled,
        provisional_kept=kept,
        provisional_changed=changed,
        provisional_retracted=retracted,
        provisional_pending=pending,
        final_since_stream=len(final_since),
        final_with_provisional=with_provisional,
        reliability_pct=_pct(kept, reconciled),
        recall_pct=_pct(with_provisional, len(final_since)),
    )
    return rows, stats


def read_gold_alerts(gold_uri: str, snapshot: manifest.Manifest | None = None) -> list[dict]:
    from smbatch.ingest.bronze import storage_options_from_env

    table = manifest.open_table(gold_uri, "alerts", snapshot, storage_options_from_env())
    if table is None:
        return []
    return table.to_pyarrow_dataset().to_table(columns=GOLD_ALERT_COLUMNS).to_pylist()


def silver_time_range(silver_uri: str, version: int | None = None) -> tuple[int, int]:
    column = _silver(silver_uri, version).to_table(columns=["block_time"])["block_time"]
    lo, hi = pc.min(column).as_py(), pc.max(column).as_py()
    if hi is None:
        raise ValueError(f"silver rỗng: {silver_uri}")
    return int(lo), int(hi)


def finalize(
    store: ServingStore, gold_uri: str, silver_uri: str, run_id: str, conn=None
) -> ReconcileStats:
    """Một lượt chốt (idempotent). ``conn`` (Postgres) ⇒ ghi thêm một dòng ``reconcile_runs``."""
    from smbatch.ingest.bronze import storage_options_from_env

    snapshot = manifest.read_latest(gold_uri, storage_options_from_env())
    silver_version = snapshot.silver_version if snapshot is not None else None
    if snapshot is not None and snapshot.silver_max_ts is not None:
        start_ts, through_ts = snapshot.silver_min_ts, snapshot.silver_max_ts
    else:  # gold trước D5: chưa có manifest ⇒ silver hiện tại
        start_ts, through_ts = silver_time_range(silver_uri)
    gold = read_gold_alerts(gold_uri, snapshot)
    provisional = store.provisional_alerts(days_between(start_ts, through_ts))
    orphan_ids = [alert_id(p) for p in orphan_provisional(gold, provisional, through_ts)]
    present = _present_in_silver(silver_uri, orphan_ids, silver_version)
    rows, stats = plan_finalization(
        gold, provisional, present, through_ts, run_id, int(time.time())
    )
    store.upsert_final(rows)
    store.set_watermark(through_ts, run_id)  # dấu commit — luôn ghi sau cùng
    if conn is not None:
        from smbatch.serve.store import ensure_store

        ensure_store(conn)
        row = asdict(stats)
        with conn.cursor() as cur:
            cur.execute(
                f"INSERT INTO reconcile_runs ({', '.join(row)})"
                f" VALUES ({', '.join(f'%({name})s' for name in row)})",
                row,
            )
        conn.commit()
    return stats


def main(argv: list[str] | None = None) -> int:
    load_env_file()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--gold-uri", default=os.environ.get("GOLD_URI", DEFAULT_GOLD_URI))
    parser.add_argument("--silver-uri", default=os.environ.get("SILVER_URI", DEFAULT_SILVER_URI))
    parser.add_argument("--run-id", default=time.strftime("%Y%m%dT%H%M%SZ", time.gmtime()))
    parser.add_argument("--no-postgres", action="store_true", help="không ghi reconcile_runs")
    args = parser.parse_args(argv)

    from smbatch.serve.cassandra import CassandraServingStore

    store = CassandraServingStore.from_env()
    conn = None
    try:
        if not args.no_postgres:
            from smbatch.postgres import connect

            conn = connect()
        stats = finalize(store, args.gold_uri, args.silver_uri, args.run_id, conn)
    finally:
        store.close()
        if conn is not None:
            conn.close()
    print(f"[finalize] run_id={args.run_id} {asdict(stats)}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
