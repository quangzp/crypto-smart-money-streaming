"""CLI kiểm bất biến dữ liệu — dùng sau mỗi lượt batch và ở bước *verify* của mọi drill.

Chạy:
    # kiểm I1, I2, I4, I5 trên lake + Postgres hiện tại; mã thoát 1 nếu có FAIL
    python -m smbatch.verify check --report reports/checks.json --record

    # I3: chụp dấu vân tay gold trước/sau sự cố rồi so
    python -m smbatch.verify fingerprint --out before.json
    python -m smbatch.verify fingerprint --out after.json
    python -m smbatch.verify compare before.json after.json

    # D6: cổng chất lượng silver → gold (mã thoát 3 khi bị chặn); mở có chủ đích kèm ghi chú
    python -m smbatch.verify gate
    python -m smbatch.verify gate --accept-quarantine --note "nguồn thêm field mới, đã xác nhận"

    # D2: đối chiếu alert Real-time ↔ Batching (Batching là chuẩn); FAIL nếu có lệch chưa giải thích
    python -m smbatch.verify parity --realtime-lake s3a://lakehouse/lake

Cấu hình qua CLI hoặc env (giống các job khác): ``BRONZE_URI``, ``SILVER_URI``,
``STREAM_QUARANTINE_URI``, ``GOLD_URI``, ``BATCH_STREAM``, ``POSTGRES_DSN``, ``MINIO_*``,
``CASSANDRA_HOSTS`` / ``CASSANDRA_USER`` / ``CASSANDRA_PASSWORD`` (I4/I5 trên ``alerts_final``,
``--serving cassandra`` mặc định; ``--serving postgres`` cho kho Postgres trước D1).
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from pathlib import Path

from smbatch.envfile import load_env_file
from smbatch.gold import manifest as gold_manifest
from smbatch.ingest.bronze import storage_options_from_env
from smbatch.rules import quality_gate
from smbatch.verify import parity, sources
from smbatch.verify.invariants import (
    FAIL,
    FINAL_STATES,
    CheckResult,
    check_bronze_accounted,
    check_converged,
    check_ingest_vs_bronze,
    check_range_coverage,
    check_served_matches_gold,
    check_unique,
    compare_fingerprints,
    fingerprint,
    skipped,
)

DEFAULT_STREAM = "transfers_v3"
# bảng gold: (khóa, cột partition dùng cho dấu vân tay)
GOLD_TABLES: dict[str, tuple[list[str], str | None]] = {
    "alerts": (["alert_id"], "date"),
    "netflow": (["entity_key", "window_start_ts"], None),
    "netflow_by_token": (["entity_key", "token_symbol", "window_start_ts"], None),
}

DATA_CHECKS_DDL = """
CREATE TABLE IF NOT EXISTS data_checks (
    run_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    label      TEXT,
    invariant  TEXT        NOT NULL,
    name       TEXT        NOT NULL,
    status     TEXT        NOT NULL,
    detail     JSONB       NOT NULL
);
"""


@dataclass(frozen=True)
class LakePaths:
    bronze: str
    silver: str
    quarantine: str
    gold: str

    def gold_table(self, name: str) -> str:
        return f"{self.gold.rstrip('/')}/{name}"


def run_checks(
    paths: LakePaths,
    conn=None,
    stream: str = DEFAULT_STREAM,
    serving=None,
    postgres_serving: bool = True,
) -> list[CheckResult]:
    """Chạy I1, I2, I4, I5.

    ``conn`` (Postgres) cho I1 dải ingest; ``serving`` (``smbatch.serve.cassandra``) cho I4/I5 trên
    ``alerts_final`` + ``alerts``. Không có ``serving`` và ``postgres_serving`` ⇒ I4/I5 dùng bảng
    ``alerts`` của Postgres (kho trước D1). Thiếu nguồn nào thì check tương ứng báo SKIP.
    """
    results: list[CheckResult] = []
    no_pg = "không có kết nối Postgres"

    bronze = sources.read_delta(paths.bronze)
    silver = sources.read_delta(paths.silver, ["dedup_key", "block_time"])
    quarantine = sources.read_delta(paths.quarantine, ["quarantine_key"])

    # I1 — dải block + ingest ↔ bronze
    ranges = sources.ingest_ranges(conn, stream) if conn is not None else None
    if ranges is None:
        results.append(skipped("I1", "range_coverage", no_pg if conn is None else "chưa có bảng"))
        results.append(skipped("I1", "ingest_vs_bronze", no_pg if conn is None else "chưa có bảng"))
    else:
        items, start = ranges
        results.append(check_range_coverage(items, start))
        loads = sources.bronze_loads(conn, stream) or {}
        counts = sources.bronze_counts_by_range(bronze) if bronze is not None else {}
        ingested = {r.from_block: r.rows for r in items if r.status == "done"}
        results.append(check_ingest_vs_bronze(ingested, loads, counts))

    # I1 — bronze ↔ silver + quarantine
    if bronze is None or silver is None:
        results.append(skipped("I1", "bronze_accounted", "chưa có bronze hoặc silver"))
    else:
        quarantine_keys = (
            set(quarantine.column("quarantine_key").to_pylist())
            if quarantine is not None
            else set()
        )
        silver_keys = set(silver.column("dedup_key").to_pylist())
        results.append(check_bronze_accounted(bronze, silver_keys, quarantine_keys))

    # I2 — duy nhất
    if silver is None:
        results.append(skipped("I2", "silver_unique", "chưa có silver"))
    else:
        results.append(check_unique(silver, ["dedup_key"], "silver_unique"))
    gold_alerts = None
    for name, (keys, _) in GOLD_TABLES.items():
        table = sources.read_delta(paths.gold_table(name))
        if table is None:
            results.append(skipped("I2", f"gold_{name}_unique", "chưa có bảng"))
            continue
        results.append(check_unique(table, keys, f"gold_{name}_unique"))
        if name == "alerts":
            gold_alerts = table

    # I4, I5 — kho phục vụ: Cassandra (Lambda D1) nếu có ``serving``, ngược lại Postgres.
    # Có manifest (D5) ⇒ so với snapshot gold đã chốt, không với silver/gold đang chạy dở.
    snapshot = gold_manifest.read_latest(paths.gold, storage_options_from_env())
    through_ts = sources.max_block_time(silver)
    if snapshot is not None and snapshot.silver_max_ts is not None:
        through_ts = snapshot.silver_max_ts
        pinned = gold_manifest.open_table(
            paths.gold, "alerts", snapshot, storage_options_from_env()
        )
        if pinned is not None:
            gold_alerts = pinned.to_pyarrow_dataset().to_table(columns=["alert_id", "signal_state"])
    if serving is not None and gold_alerts is not None and through_ts is not None:
        served_states, provisional = sources.cassandra_served(serving, silver)
    elif postgres_serving and serving is None and conn is not None and gold_alerts is not None:
        served = sources.served_alerts(conn)
        served_states = None if served is None else {a: s for a, (s, _) in served.items()}
        provisional = (
            None
            if served is None
            else {a: ts for a, (s, ts) in served.items() if s not in FINAL_STATES}
        )
    else:
        served_states = provisional = None
    if served_states is None or gold_alerts is None:
        reason = (
            "chưa có gold alerts / silver hoặc kho phục vụ"
            if serving is not None or conn is not None
            else "không có kho phục vụ (Cassandra/Postgres)"
        )
        results.append(skipped("I4", "served_matches_gold", reason))
        results.append(skipped("I5", "converged", reason))
    else:
        gold_states = dict(
            zip(
                gold_alerts.column("alert_id").to_pylist(),
                gold_alerts.column("signal_state").to_pylist(),
                strict=True,
            )
        )
        results.append(check_served_matches_gold(gold_states, served_states))
        results.append(check_converged(provisional, through_ts))
    return results


def shared_cex_addresses(seed_path: str | Path | None = None) -> set[str]:
    """Địa chỉ CEX trong bộ nhãn chung của hai luồng: seed list + nhãn tay."""
    from smbatch.rules.schema import load_manual_labels, load_registry

    labels = [*load_registry(seed_path), *load_manual_labels()]
    return {label.address for label in labels if label.entity_type == "CEX"}


def run_parity(
    paths: LakePaths,
    realtime_lake: str,
    shared_cex: set[str],
    tolerance: float = parity.DEFAULT_TOLERANCE,
) -> CheckResult:
    """D2 trên dữ liệu thật: gold alerts của hai luồng + silver để giải thích chỗ lệch."""
    root = realtime_lake.rstrip("/")
    realtime = sources.realtime_alerts(f"{root}/gold/alerts")
    batch = sources.batch_alerts(paths.gold_table("alerts"))
    if realtime is None or batch is None:
        return skipped("D2", "rule_parity", "chưa có gold alerts của một trong hai luồng")
    ids = parity.diff_ids(realtime, batch)
    realtime_seen = sources.silver_values(f"{root}/silver/transfers", ids) or {}
    batch_seen = sources.silver_values(paths.silver, ids) or {}
    report = parity.classify(realtime, batch, realtime_seen, batch_seen, shared_cex, tolerance)
    return parity.check_parity(report)


def run_gate(quality_uri: str, accept: bool = False, note: str = "") -> int:
    """In trạng thái cổng; ``accept`` ⇒ thêm dòng ``ACCEPTED`` (giữ khoá ghi bảng)."""
    from smbatch.lakelock import run_exclusive

    options = storage_options_from_env()
    if accept:

        def job() -> int:
            try:
                record = quality_gate.accept(quality_uri, note, options)
            except ValueError as exc:
                print(f"[gate] {exc}", flush=True)
                return 2
            print(f"[gate] ACCEPTED rows={record['rows']} note={record['note']!r}", flush=True)
            return 0

        return run_exclusive([quality_uri], job)
    current = quality_gate.latest(quality_uri, options)
    if quality_gate.is_open(current):
        status = current["status"] if current else "EMPTY (chưa có lượt silver nào)"
        print(f"[gate] {status}", flush=True)
        return 0
    print(f"[gate] BLOCKED by_reason={current['by_reason']} alerts={current['alerts']}", flush=True)
    return quality_gate.EXIT_QUALITY_GATE


def gold_fingerprints(paths: LakePaths) -> dict[str, dict]:
    out: dict[str, dict] = {}
    for name, (keys, partition) in GOLD_TABLES.items():
        table = sources.read_delta(paths.gold_table(name))
        if table is not None:
            out[name] = fingerprint(table, keys, partition)
    return out


def compare_reports(before: dict[str, dict], after: dict[str, dict]) -> list[CheckResult]:
    results = []
    for name in sorted(set(before) | set(after)):
        if name not in before or name not in after:
            results.append(skipped("I3", f"gold_{name}_identical", "chỉ có ở một bên"))
            continue
        results.append(compare_fingerprints(f"gold_{name}_identical", before[name], after[name]))
    return results


def record(conn, results: Sequence[CheckResult], label: str | None) -> None:
    with conn.cursor() as cur:
        cur.execute(DATA_CHECKS_DDL)
        for r in results:
            cur.execute(
                "INSERT INTO data_checks (label, invariant, name, status, detail)"
                " VALUES (%s, %s, %s, %s, %s)",
                (label, r.invariant, r.name, r.status, json.dumps(r.detail, default=str)),
            )
    conn.commit()


def print_results(results: Sequence[CheckResult]) -> None:
    for r in results:
        detail = json.dumps(r.detail, ensure_ascii=False, default=str)
        print(f"[{r.status:7}] {r.invariant} {r.name:28} {detail}", flush=True)
    failed = sum(r.failed for r in results)
    print(f"== {len(results)} check, {failed} FAIL", flush=True)


def _paths(args: argparse.Namespace) -> LakePaths:
    return LakePaths(args.bronze_uri, args.silver_uri, args.quarantine_uri, args.gold_uri)


def _add_lake_args(parser: argparse.ArgumentParser) -> None:
    env = os.environ.get
    parser.add_argument("--bronze-uri", default=env("BRONZE_URI", "data/lake/batch/bronze"))
    parser.add_argument(
        "--silver-uri", default=env("SILVER_URI", "data/lake/batch/silver/transfers")
    )
    parser.add_argument(
        "--quarantine-uri",
        default=env("STREAM_QUARANTINE_URI", "data/lake/batch/silver/quarantine"),
    )
    parser.add_argument("--gold-uri", default=env("GOLD_URI", "data/lake/batch/gold"))


def main(argv: list[str] | None = None) -> int:
    load_env_file()
    parser = argparse.ArgumentParser(prog="python -m smbatch.verify", description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    check = sub.add_parser("check", help="kiểm I1, I2, I4, I5")
    _add_lake_args(check)
    check.add_argument("--stream", default=os.environ.get("BATCH_STREAM", DEFAULT_STREAM))
    check.add_argument("--no-postgres", action="store_true", help="bỏ các check cần Postgres")
    check.add_argument(
        "--serving",
        choices=("cassandra", "postgres", "none"),
        default=os.environ.get("VERIFY_SERVING", "cassandra"),
        help="kho phục vụ cho I4/I5: Cassandra alerts_final (mặc định, D1) | Postgres | bỏ qua",
    )
    check.add_argument("--report", type=Path, help="ghi kết quả JSON ra file")
    check.add_argument("--record", action="store_true", help="ghi vào bảng Postgres data_checks")
    check.add_argument("--label", help="nhãn lượt kiểm (ví dụ tên drill)")

    fp = sub.add_parser("fingerprint", help="chụp dấu vân tay gold (I3)")
    _add_lake_args(fp)
    fp.add_argument("--out", type=Path, required=True)

    cmp = sub.add_parser("compare", help="so hai dấu vân tay (I3)")
    cmp.add_argument("before", type=Path)
    cmp.add_argument("after", type=Path)

    par = sub.add_parser("parity", help="D2: đối chiếu alert Real-time ↔ Batching")
    _add_lake_args(par)
    par.add_argument(
        "--realtime-lake",
        default=os.environ.get("LAKE_ROOT", "s3a://lakehouse/lake"),
        help="gốc lake của luồng Real-time (smplatform LAKE_ROOT)",
    )
    par.add_argument("--tolerance", type=float, default=parity.DEFAULT_TOLERANCE)
    par.add_argument("--report", type=Path, help="ghi kết quả JSON ra file")

    gate = sub.add_parser("gate", help="D6: cổng chất lượng silver → gold")
    gate.add_argument(
        "--quality-uri",
        default=os.environ.get("STREAM_QUALITY_URI", quality_gate.DEFAULT_QUALITY_URI),
    )
    gate.add_argument("--accept-quarantine", action="store_true", help="mở cổng đang bị chặn")
    gate.add_argument("--note", default="", help="bắt buộc khi --accept-quarantine: ai, vì sao")

    args = parser.parse_args(argv)

    if args.command == "gate":
        return run_gate(args.quality_uri, args.accept_quarantine, args.note)

    if args.command == "parity":
        result = run_parity(
            _paths(args), args.realtime_lake, shared_cex_addresses(), args.tolerance
        )
        print_results([result])
        if args.report:
            args.report.parent.mkdir(parents=True, exist_ok=True)
            args.report.write_text(
                json.dumps(asdict(result), indent=2, ensure_ascii=False, default=str),
                encoding="utf-8",
            )
        return 1 if result.failed else 0

    if args.command == "fingerprint":
        report = gold_fingerprints(_paths(args))
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(json.dumps(report, indent=2, sort_keys=True), encoding="utf-8")
        print(f"[fingerprint] {sum(len(v) for v in report.values())} partition -> {args.out}")
        return 0

    if args.command == "compare":
        before = json.loads(args.before.read_text(encoding="utf-8"))
        after = json.loads(args.after.read_text(encoding="utf-8"))
        results = compare_reports(before, after)
        print_results(results)
        return 1 if any(r.failed for r in results) else 0

    conn = serving = None
    if not args.no_postgres:
        from smbatch.postgres import connect

        conn = connect()
    if args.serving == "cassandra":
        from smbatch.serve.cassandra import CassandraServingStore

        try:
            serving = CassandraServingStore.from_env()
        except Exception as exc:  # noqa: BLE001 — không có Cassandra ⇒ I4/I5 SKIP
            print(f"[verify] không kết nối được Cassandra: {exc}", flush=True)
    try:
        results = run_checks(
            _paths(args),
            conn,
            args.stream,
            serving=serving,
            postgres_serving=args.serving == "postgres",
        )
        if args.record and conn is not None:
            record(conn, results, args.label)
    finally:
        if conn is not None:
            conn.close()
        if serving is not None:
            serving.close()
    print_results(results)
    if args.report:
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(
            json.dumps([asdict(r) for r in results], indent=2, ensure_ascii=False, default=str),
            encoding="utf-8",
        )
    return 1 if any(r.status == FAIL for r in results) else 0


if __name__ == "__main__":
    sys.exit(main())
