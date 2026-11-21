"""Đối soát ``provisional`` ↔ ``final`` / ``retracted`` ở kho phục vụ + reliability % (T3.3c).

Chạy sau ``batch.gold.publish`` trong cùng chu kỳ (silver → gold → publish → reconcile). Publish đã
ghi đè mọi ``provisional`` có bản trong gold; việc còn lại ở đây (``gold.md`` §2.3):

1. **Rút lại provisional mồ côi:** dòng còn ``provisional`` dù dữ liệu đã chốt tới ``through_ts``
   (``block_time`` lớn nhất của silver) ⇒ batch không ra kết quả đó ⇒ ``retracted``. Alert:
   ``source_missing`` khi giao dịch không có trong silver (websocket thấy bản chưa chốt), ngược lại
   ``rule_not_met`` (có giao dịch nhưng rule không bắn trên dữ liệu đã chốt — nhãn/giá/ngưỡng khác).
   Cửa sổ netflow đã đóng (``start + W ≤ through_ts``) ⇒ ``no_transactions``. Chưa chốt tới thì
   giữ ``provisional`` (đối soát lượt sau).
2. **Reliability %** = alert ``provisional`` thành ``final`` cùng severity / alert ``provisional``
   đã đối soát (``final`` + ``retracted``) — Success Metric #4 (≥ 95%). **Recall luồng Real-time** =
   alert ``final`` có bản ``provisional`` / alert ``final`` kể từ alert ``provisional`` đầu tiên
   (trước đó luồng Real-time chưa chạy). Ghi một dòng ``reconcile_runs`` mỗi lượt.

Giới hạn: ``provisional`` tới sau khi batch đã chốt dòng đó bị chặn ghi (cấm hạ cấp) nên không
được tính là đã có bản ``provisional`` (recall thấp hơn thực tế một chút).

Chạy:
    python -m smbatch.gold.reconcile --silver-uri s3://lakehouse/lake/batch/silver/transfers

Cấu hình: ``SILVER_URI``, ``GOLD_CONFIG``, ``POSTGRES_DSN``, ``MINIO_*``.
"""

from __future__ import annotations

import argparse
import os
import sys
from dataclasses import asdict, dataclass

import pyarrow.compute as pc
import pyarrow.dataset as ds
from deltalake import DeltaTable

from smbatch.envfile import load_env_file
from smbatch.ingest.bronze import storage_options_from_env
from smbatch.postgres import connect
from smbatch.rules.schema import load_config
from smbatch.serve.store import ensure_store

DEFAULT_SILVER_URI = "data/lake/batch/silver/transfers"


@dataclass(frozen=True)
class ReconcileStats:
    through_ts: int
    retracted_alerts: int
    retracted_windows: int
    provisional_reconciled: int
    provisional_kept: int
    provisional_changed: int
    provisional_retracted: int
    provisional_pending: int
    final_since_stream: int
    final_with_provisional: int
    reliability_pct: float | None
    recall_pct: float | None


def _silver(silver_uri: str, version: int | None = None) -> ds.Dataset:
    return DeltaTable(
        silver_uri, version=version, storage_options=storage_options_from_env()
    ).to_pyarrow_dataset()


def silver_through_ts(silver_uri: str) -> int:
    """``block_time`` lớn nhất của silver — dữ liệu đã chốt tới đây."""
    value = pc.max(_silver(silver_uri).to_table(columns=["block_time"])["block_time"]).as_py()
    if value is None:
        raise ValueError(f"silver rỗng: {silver_uri}")
    return int(value)


def _present_in_silver(silver_uri: str, keys: list[str], version: int | None = None) -> set[str]:
    if not keys:
        return set()
    table = _silver(silver_uri, version).to_table(
        columns=["dedup_key"], filter=pc.field("dedup_key").isin(keys)
    )
    return set(table["dedup_key"].to_pylist())


def _retract_orphan_alerts(cur, through_ts: int, silver_uri: str) -> int:
    cur.execute(
        "SELECT alert_id FROM alerts WHERE signal_state = 'provisional' AND block_time <= %s",
        (through_ts,),
    )
    orphans = [row["alert_id"] for row in cur.fetchall()]
    present = _present_in_silver(silver_uri, orphans)
    by_reason = {
        "rule_not_met": [a for a in orphans if a in present],
        "source_missing": [a for a in orphans if a not in present],
    }
    for reason, alert_ids in by_reason.items():
        cur.execute(
            """
            UPDATE alerts
               SET signal_state = 'retracted', retract_reason = %s,
                   provisional_severity = severity, updated_at = now()
             WHERE alert_id = ANY(%s) AND signal_state = 'provisional'
            """,
            (reason, alert_ids),
        )
    return len(orphans)


def _retract_orphan_windows(cur, through_ts: int, window_seconds: int) -> int:
    total = 0
    for table in ("netflow", "netflow_by_token"):
        cur.execute(
            f"""
            UPDATE {table}
               SET signal_state = 'retracted', retract_reason = 'no_transactions',
                   updated_at = now()
             WHERE signal_state = 'provisional' AND window_start_ts + %s <= %s
            """,
            (window_seconds, through_ts),
        )
        total += cur.rowcount
    return total


_RELIABILITY_SQL = """
WITH since AS (
    SELECT min(block_time) AS ts FROM alerts
     WHERE provisional_severity IS NOT NULL OR signal_state = 'provisional'
)
SELECT
    count(*) FILTER (WHERE provisional_severity IS NOT NULL
                       AND signal_state IN ('final', 'retracted')) AS provisional_reconciled,
    count(*) FILTER (WHERE signal_state = 'final'
                       AND provisional_severity = severity) AS provisional_kept,
    count(*) FILTER (WHERE signal_state = 'final'
                       AND provisional_severity <> severity) AS provisional_changed,
    count(*) FILTER (WHERE signal_state = 'retracted'
                       AND provisional_severity IS NOT NULL) AS provisional_retracted,
    count(*) FILTER (WHERE signal_state = 'provisional') AS provisional_pending,
    count(*) FILTER (WHERE signal_state = 'final'
                       AND block_time >= (SELECT ts FROM since)) AS final_since_stream,
    count(*) FILTER (WHERE signal_state = 'final'
                       AND provisional_severity IS NOT NULL) AS final_with_provisional
FROM alerts
"""


def _pct(part: int, whole: int) -> float | None:
    return round(100.0 * part / whole, 2) if whole else None


def reconcile(conn, silver_uri: str, window_seconds: int, through_ts: int | None = None):
    """Một lượt đối soát (idempotent) → ``ReconcileStats``; ghi ``reconcile_runs``. Tự commit."""
    ensure_store(conn)
    if through_ts is None:
        through_ts = silver_through_ts(silver_uri)
    with conn.cursor() as cur:
        retracted_alerts = _retract_orphan_alerts(cur, through_ts, silver_uri)
        retracted_windows = _retract_orphan_windows(cur, through_ts, window_seconds)
        cur.execute(_RELIABILITY_SQL)
        counts = cur.fetchone()
        stats = ReconcileStats(
            through_ts=through_ts,
            retracted_alerts=retracted_alerts,
            retracted_windows=retracted_windows,
            **counts,
            reliability_pct=_pct(counts["provisional_kept"], counts["provisional_reconciled"]),
            recall_pct=_pct(counts["final_with_provisional"], counts["final_since_stream"]),
        )
        row = asdict(stats)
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
    parser.add_argument("--silver-uri", default=os.environ.get("SILVER_URI", DEFAULT_SILVER_URI))
    parser.add_argument("--config", default=os.environ.get("GOLD_CONFIG"))
    parser.add_argument(
        "--through-ts", type=int, default=None, help="mặc định: block_time lớn nhất của silver"
    )
    args = parser.parse_args(argv)
    window_seconds = load_config(args.config).window_seconds
    with connect() as conn:
        stats = reconcile(conn, args.silver_uri, window_seconds, args.through_ts)
    print(f"[reconcile] {asdict(stats)}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
