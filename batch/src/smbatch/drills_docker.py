"""Drill dữ liệu GĐ6 cần Postgres + Cassandra (stack Docker): một chu kỳ batch thật, có tiêm lỗi.

Khác ``smbatch.drills`` (offline, ``InMemoryRangeStore``): ở đây mọi bước là CLI thật của luồng
Batching chạy thành tiến trình con, với Postgres (dải ingest, ``bronze_loads``, kho ``alerts``,
khoá ghi) và Cassandra (``alerts`` của Real-time, ``alerts_final``) của docker-compose::

    simulator.db ─► simulator (:8000) ─► proxy lỗi (:8100) ─► batch_ingest_cli ─► raw
      ─► bronze_loader_cli ─► silver.job ─► gold.job ─► gold.publish ─► gold.finalize ─► verify

- **DD8-I5** (chạy ngay sau DD8 của ``smplatform.drills``: Real-time có khoảng trống trong
  Cassandra): ``finalize`` từ gold sạch (làn ``baseline`` của bộ offline) ⇒ ``alerts_final`` có
  bản ``final`` cho alert Real-time đã bỏ lỡ; ``verify check`` I4 + I5.
- **DD3-PG** ``kill -9`` ``batch_ingest_cli`` giữa cửa sổ (lease hết hạn ⇒ dải được làm lại);
  ``bronze_loader_cli`` sau khi ghi bronze, trước khi ghi ``bronze_loads`` (khoá bảng giữ INSERT);
  ``gold.publish`` giữa transaction (khoá bảng cuối) ⇒ Postgres không đổi, chạy lại ⇒ đủ.
  ``verify check`` I1, I2, I4, I5.
- **DD9** cùng chu kỳ: proxy giấu trên ``/v3`` block của một alert Real-time đã thấy (chạy
  ``smplatform.drills seed`` trước để có alert provisional) ⇒ ``alerts_final`` ghi ``retracted``
  lý do ``source_missing``; I4 (không hạ cấp, khớp gold).

Chạy (Windows/Linux, venv gốc; Postgres cổng 5433, Cassandra 9042)::

    python -m smbatch.drills_docker run DD8-I5        # sau smplatform.drills run DD8
    python -m smbatch.drills_docker run DD3-PG DD9    # sau smplatform.drills seed
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path

import httpx

from smbatch import drills as offline
from smbatch.drills import DEFAULT_RESULTS, DEFAULT_WINDOW, REPO, DrillResult, Lane
from smbatch.verify.invariants import FAIL, PASS, SKIP, CheckResult

ENV_NAME = "local-docker"
ADMIN_DSN = os.environ.get(
    "DRILL_ADMIN_DSN", "postgresql://smart_money:smart_money_dev@localhost:5433/smart_money"
)
DB_NAME = "smart_money_drills"
SIM_URL = "http://localhost:8000"
PROXY_URL = "http://localhost:8100"
STREAM = "transfers_v3"
LEASE_S = 5


def dsn() -> str:
    return ADMIN_DSN.rsplit("/", 1)[0] + f"/{DB_NAME}"


def job_env() -> dict[str, str]:
    """Job batch dùng Postgres của drill (có khoá ghi thật) và Cassandra local."""
    return {
        "POSTGRES_DSN": dsn(),
        "LAKE_WRITER_LOCK": "1",
        "CASSANDRA_HOSTS": "localhost",
        "BATCH_STREAM": STREAM,
    }


# ---------------------------------------------------------------- Postgres / Cassandra


def reset_database() -> None:
    """DB riêng cho drill (không đụng ``smart_money``), tạo sẵn bảng để khoá được."""
    import psycopg

    with psycopg.connect(ADMIN_DSN, autocommit=True) as admin:
        admin.execute(f"DROP DATABASE IF EXISTS {DB_NAME} WITH (FORCE)")
        admin.execute(f"CREATE DATABASE {DB_NAME}")
    from smbatch.ingest.bronze_loader import DDL as BRONZE_DDL
    from smbatch.serve.store import ensure_store

    with psycopg.connect(dsn()) as conn:
        conn.execute(BRONZE_DDL)
        conn.commit()
        ensure_store(conn)


def pg_one(sql: str, *params) -> int:
    import psycopg

    try:
        with psycopg.connect(dsn()) as conn:
            row = conn.execute(sql, params).fetchone()
            return int(row[0]) if row and row[0] is not None else 0
    except psycopg.errors.UndefinedTable:
        return 0


def blocked_backends() -> int:
    """Số backend của DB drill đang chờ khoá bảng (job đã tới đúng điểm bị giữ)."""
    return pg_one(
        "SELECT count(*) FROM pg_stat_activity WHERE datname = %s AND wait_event_type = 'Lock'",
        DB_NAME,
    )


@contextmanager
def hold_lock(table: str, mode: str) -> Iterator[None]:
    """Giữ ``LOCK TABLE`` trong một transaction mở ⇒ INSERT của job bị treo tại đó."""
    import psycopg

    conn = psycopg.connect(dsn())
    try:
        conn.execute(f"LOCK TABLE {table} IN {mode} MODE")
        yield
    finally:
        conn.rollback()
        conn.close()


def cassandra():
    from cassandra.cluster import Cluster

    cluster = Cluster(["localhost"], port=9042)
    return cluster, cluster.connect("smart_money")


def reset_final() -> None:
    cluster, s = cassandra()
    try:
        for t in ("alerts_final", "finalization_watermark"):
            s.execute(f"TRUNCATE {t}", timeout=120)
    finally:
        cluster.shutdown()


def cassandra_rows(table: str) -> list[dict]:
    cluster, s = cassandra()
    try:
        return [r._asdict() for r in s.execute(f"SELECT * FROM {table}", timeout=120)]
    finally:
        cluster.shutdown()


def block_of(db_path: str, tx_hash: str) -> int:
    conn = sqlite3.connect(db_path)
    try:
        row = conn.execute(
            "SELECT block_number FROM transfers WHERE lower(tx_hash) = ? LIMIT 1",
            (tx_hash.lower(),),
        ).fetchone()
    finally:
        conn.close()
    if row is None:
        raise RuntimeError(f"không thấy {tx_hash} trong {db_path}")
    return int(row[0])


# ---------------------------------------------------------------- simulator + proxy


def _wait_http(url: str, timeout: float = 120) -> None:
    t0 = time.monotonic()
    while time.monotonic() - t0 < timeout:
        try:
            if httpx.get(url, timeout=2).status_code < 500:
                return
        except httpx.HTTPError:
            pass
        time.sleep(0.5)
    raise TimeoutError(url)


def _stop(proc: subprocess.Popen) -> None:
    if proc.poll() is None:
        offline._kill_tree(proc)


@contextmanager
def data_api(lane: Lane, db_path: str, faults: dict) -> Iterator[None]:
    """Simulator (head = cuối DB, đứng yên) + proxy lỗi, hai tiến trình thật."""
    env = {**os.environ, "PYTHONPATH": str(REPO / "simulator" / "src")}
    sim_env = env | {"SIM_DB_PATH": db_path, "SIM_START_AT": "max", "SIM_SPEED": "0.000001"}
    procs = []
    try:
        with lane.log("simulator").open("w", encoding="utf-8") as log:
            procs.append(
                subprocess.Popen(
                    [sys.executable, "-m", "simulator.server"],
                    env=sim_env,
                    cwd=REPO,
                    stdout=log,
                    stderr=subprocess.STDOUT,
                )
            )
        _wait_http(f"{SIM_URL}/v3/head")
        with lane.log("proxy").open("w", encoding="utf-8") as log:
            procs.append(
                subprocess.Popen(
                    [sys.executable, "-m", "simulator.faultproxy", "--upstream", SIM_URL],
                    env=env,
                    cwd=REPO,
                    stdout=log,
                    stderr=subprocess.STDOUT,
                )
            )
        _wait_http(f"{PROXY_URL}/_proxy/stats")
        httpx.put(f"{PROXY_URL}/_proxy/faults", json=faults, timeout=5).raise_for_status()
        yield
        lane.root.joinpath("proxy-stats.json").write_text(
            httpx.get(f"{PROXY_URL}/_proxy/stats", timeout=5).text, encoding="utf-8"
        )
    finally:
        for p in reversed(procs):
            _stop(p)


# ---------------------------------------------------------------- bước batch


def ingest(
    lane: Lane,
    name: str,
    window: tuple[int, int],
    range_blocks: int = 500,
    page_limit: int = 100,  # nhiều trang/dải ⇒ kill rơi giữa một dải đang leased
    **kw,
):
    args = [
        "--api-base-url", PROXY_URL,
        "--raw-uri", lane.path("raw"),
        "--start-block", str(window[0]),
        "--range-blocks", str(range_blocks),
        "--lease-seconds", str(LEASE_S),
        "--page-limit", str(page_limit),
        "--confirmations", "0",
        "--once",
    ]  # fmt: skip
    return offline.run_job(
        lane, name, "smbatch.ingest.batch_ingest_cli", args, env_extra=job_env(), **kw
    )


def bronze(lane: Lane, name: str, **kw):
    args = ["--raw-uri", lane.path("raw"), "--bronze-uri", lane.lake.bronze, "--once"]
    return offline.run_job(
        lane, name, "smbatch.ingest.bronze_loader_cli", args, env_extra=job_env(), **kw
    )


def publish(lane: Lane, name: str, **kw):
    args = ["--gold-uri", lane.lake.gold]
    return offline.run_job(lane, name, "smbatch.gold.publish", args, env_extra=job_env(), **kw)


def finalize(lane: Lane, gold_uri: str, silver_uri: str, postgres: bool = True):
    args = ["--gold-uri", gold_uri, "--silver-uri", silver_uri]
    if not postgres:
        args.append("--no-postgres")
    return offline.run_job(lane, "finalize", "smbatch.gold.finalize", args, env_extra=job_env())


def verify(lane: Lane, paths, postgres: bool = True) -> list[CheckResult]:
    report = lane.root / "verify.json"
    args = [
        "check",
        "--bronze-uri", paths.bronze,
        "--silver-uri", paths.silver,
        "--quarantine-uri", paths.quarantine,
        "--gold-uri", paths.gold,
        "--serving", "cassandra",
        "--report", str(report),
    ]  # fmt: skip
    if not postgres:
        args.append("--no-postgres")
    offline.run_job(lane, "verify", "smbatch.verify", args, env_extra=job_env())
    rows = json.loads(report.read_text(encoding="utf-8"))
    return [CheckResult(r["invariant"], r["name"], r["status"], r.get("detail", {})) for r in rows]


def parity(lane: Lane, paths, realtime_lake: str) -> CheckResult:
    report = lane.root / "parity.json"
    args = [
        "parity",
        "--bronze-uri", paths.bronze,
        "--silver-uri", paths.silver,
        "--quarantine-uri", paths.quarantine,
        "--gold-uri", paths.gold,
        "--realtime-lake", realtime_lake,
        "--report", str(report),
    ]  # fmt: skip
    offline.run_job(lane, "parity", "smbatch.verify", args, env_extra=job_env())
    r = json.loads(report.read_text(encoding="utf-8"))
    return CheckResult(r["invariant"], r["name"], r["status"], r.get("detail", {}))


def wait_until(pred: Callable[[], bool], timeout: float) -> bool:
    t0 = time.monotonic()
    while time.monotonic() - t0 < timeout:
        if pred():
            return True
        time.sleep(0.2)
    return False


# ---------------------------------------------------------------- drill


class Bench:
    def __init__(self, work: Path, db_path: str, window: tuple[int, int]) -> None:
        self.work = work
        self.db_path = db_path
        self.window = window

    def lane(self, name: str) -> Lane:
        root = self.work / name
        if root.exists():
            shutil.rmtree(root)
        return Lane(root)

    # DD8 phần I5 — Batching lấp khoảng trống của Real-time
    def dd8_i5(self) -> DrillResult:
        r = DrillResult("DD8-I5", "Batching lấp dải Real-time bỏ do quá retention (sau DD8)")
        base = Lane(self.work / "baseline")
        if not Path(base.lake.gold).exists():
            raise RuntimeError("chưa có làn baseline offline — chạy python -m smbatch.drills run")
        lane = self.lane("dd8-i5")
        provisional = cassandra_rows("alerts")
        reset_final()
        gold_alerts = offline.count_rows(base.lake.gold_table("alerts"))
        code, seconds = finalize(lane, base.lake.gold, base.lake.silver, postgres=False)
        r.require(f"finalize thoát 0 ({code})", code == 0)
        r.rto_s = round(seconds, 1)
        final = cassandra_rows("alerts_final")
        filled = [
            a
            for a in final
            if a.get("signal_state") == "final" and not a.get("provisional_severity")
        ]
        r.notes.append(
            f"Real-time có {len(provisional)} alert provisional (sau DD8), gold {gold_alerts}; "
            f"alerts_final {len(final)} dòng, {len(filled)} bản final Real-time chưa từng thấy"
        )
        r.require("gold có alert mà Real-time bỏ lỡ", gold_alerts > len(provisional))
        r.require("alerts_final có bản final cho alert Real-time bỏ lỡ", len(filled) >= 1)
        r.checks = [
            c for c in verify(lane, base.lake, postgres=False) if c.invariant in ("I4", "I5")
        ]
        r.require("I4 + I5 đã chạy (không SKIP)", all(c.status != SKIP for c in r.checks))
        return r

    # DD3 phần Postgres + DD9 — một chu kỳ batch thật
    def cycle(self) -> tuple[DrillResult, DrillResult]:
        dd3 = DrillResult("DD3-PG", "kill -9 batch_ingest_cli, bronze_loader_cli, gold.publish")
        dd9 = DrillResult("DD9", "block Real-time đã thấy biến mất ở nguồn chốt (/v3)")
        lane = self.lane("cycle")
        reset_database()
        reset_final()
        provisional = cassandra_rows("alerts")
        if not provisional:
            raise RuntimeError("Cassandra chưa có alert Real-time — chạy smplatform.drills seed")
        target = sorted(provisional, key=lambda a: (a["ts"], a["tx_hash"]))[0]
        block = block_of(self.db_path, target["tx_hash"])
        dd9.notes.append(
            f"giấu block {block} (alert {target['tx_hash'][:12]}…, {target['severity']}) trên /v3; "
            f"Real-time có {len(provisional)} alert"
        )
        offline.write_prices(lane)
        faults = {
            "paths": ["/v3/"],
            "drop_blocks": [[block, block]],
            "latency_ms": 300,
            "latency_rate": 1.0,
            "seed": 9,
        }
        rto = 0.0
        with data_api(lane, self.db_path, faults):
            done = "SELECT count(*) FROM ingest_ranges WHERE status = 'done'"
            leased = "SELECT count(*) FROM ingest_ranges WHERE status = 'leased'"
            code, _ = ingest(
                lane,
                "ingest-killed",
                self.window,
                kill_when=lambda: pg_one(done) >= 3 and pg_one(leased) >= 1,
            )
            n_done = pg_one(done)
            dd3.notes.append(
                f"ingest bị giết sau {n_done} dải done, {pg_one(leased)} dải leased dở"
            )
            dd3.require("ingest bị giết giữa cửa sổ", code == "killed" and 3 <= n_done < 12)
            time.sleep(LEASE_S + 1)  # lease dải đang dở hết hạn ⇒ lượt sau nhận lại
            code, seconds = ingest(lane, "ingest-rerun", self.window)
            rto += seconds
            dd3.require(f"ingest chạy lại thoát 0 ({code})", code == 0)
        retried = pg_one("SELECT count(*) FROM ingest_ranges WHERE attempts > 1")
        dd3.notes.append(f"{retried} dải được nhận lại sau khi lease hết hạn")
        dd3.require("có dải làm lại nhờ lease", retried >= 1)

        loads = "SELECT count(*) FROM bronze_loads"
        with hold_lock("bronze_loads", "EXCLUSIVE"):
            code, _ = bronze(
                lane,
                "bronze-killed",
                kill_when=lambda: offline.commits(lane.lake.bronze) >= 1
                and blocked_backends() >= 1,
                timeout=600,
            )
        bronze_commits = offline.commits(lane.lake.bronze)
        dd3.notes.append(
            f"bronze_loader bị giết khi đã ghi {bronze_commits} commit bronze, "
            f"bronze_loads {pg_one(loads)} dòng"
        )
        dd3.require(
            "bronze_loader bị giết sau khi ghi bronze, trước khi ghi bronze_loads",
            code == "killed" and bronze_commits >= 1 and pg_one(loads) == 0,
        )
        code, seconds = bronze(lane, "bronze-rerun")
        rto += seconds
        dd3.require(f"bronze_loader chạy lại thoát 0 ({code})", code == 0)

        for step, fn in (("silver", offline.silver), ("gold", offline.gold)):
            code, seconds = fn(lane, env_extra=job_env())
            rto += seconds
            dd3.require(f"{step} thoát 0 ({code})", code == 0)

        gold_alerts = offline.count_rows(lane.lake.gold_table("alerts"))
        with hold_lock("netflow_by_token", "SHARE"):
            code, _ = publish(lane, "publish-killed", kill_when=lambda: blocked_backends() >= 1)
        after_kill = (
            pg_one("SELECT count(*) FROM alerts"),
            pg_one("SELECT count(*) FROM gold_publish"),
        )
        dd3.notes.append(
            f"publish bị giết giữa transaction ⇒ Postgres alerts/gold_publish = {after_kill}"
        )
        dd3.require(
            "publish bị giết, Postgres không đổi (rollback)",
            code == "killed" and after_kill == (0, 0),
        )
        code, seconds = publish(lane, "publish-rerun")
        rto += seconds
        published = (
            pg_one("SELECT count(*) FROM alerts"),
            pg_one("SELECT count(*) FROM gold_publish"),
        )
        dd3.notes.append(
            f"publish lại ⇒ alerts {published[0]} (gold {gold_alerts}), gold_publish {published[1]}"
        )
        dd3.require(
            f"publish chạy lại thoát 0 ({code}), đủ alert",
            code == 0 and published == (gold_alerts, 1),
        )
        dd3.rto_s = round(rto, 1)
        dd3.notes.append("RTO = thời gian chạy lại ingest + bronze + silver + gold + publish")

        code, _ = finalize(lane, lane.lake.gold, lane.lake.silver)
        dd9.require(f"finalize thoát 0 ({code})", code == 0)
        checks = verify(lane, lane.lake)
        dd3.checks = [c for c in checks if c.invariant in ("I1", "I2", "I4", "I5")]
        dd3.require("I1/I2/I4/I5 đã chạy (không SKIP)", all(c.status != SKIP for c in dd3.checks))

        final = {(a["tx_hash"], a["log_index"]): a for a in cassandra_rows("alerts_final")}
        row = final.get((target["tx_hash"], target["log_index"]))
        silver = offline.sources.read_delta(lane.lake.silver, ["tx_hash"])
        in_silver = silver is not None and target["tx_hash"] in set(
            silver.column("tx_hash").to_pylist()
        )
        state = None if row is None else (row.get("signal_state"), row.get("retract_reason"))
        dd9.notes.append(
            f"alerts_final của alert bị giấu: {state}; tx còn trong silver: {in_silver}"
        )
        dd9.require("tx bị giấu không có trong silver", not in_silver)
        dd9.require(
            "alert Real-time đó thành retracted / source_missing",
            state == ("retracted", "source_missing"),
        )
        others = [a for k, a in final.items() if k != (target["tx_hash"], target["log_index"])]
        dd9.notes.append(f"alerts_final còn lại: {[a.get('signal_state') for a in others]}")
        dd9.checks = [c for c in checks if c.invariant in ("I4", "I5")]
        return dd3, dd9


def dd12(bench: Bench, realtime_lake: Path) -> DrillResult:
    """Một chu kỳ đầy đủ trên cả lịch sử DB, không tiêm lỗi: I1–I5 + D2 parity."""
    r = DrillResult("DD12", "chu kỳ đầy đủ trên dữ liệu thật: verify check + parity (D2)")
    if not (realtime_lake / "gold" / "alerts").exists():
        raise RuntimeError(
            f"chưa có lake Real-time ở {realtime_lake} — chạy smplatform.drills seed --full"
        )
    lane = bench.lane("dd12")
    reset_database()
    reset_final()
    provisional = cassandra_rows("alerts")
    offline.write_prices(lane)
    window = bench.window
    rto = 0.0
    with data_api(lane, bench.db_path, {}):
        code, seconds = ingest(
            lane, "ingest", window, range_blocks=5000, page_limit=5000, timeout=7200
        )
        rto += seconds
        r.require(f"ingest thoát 0 ({code})", code == 0)
    steps = (
        ("bronze", lambda: bronze(lane, "bronze", timeout=7200)),
        ("silver", lambda: offline.silver(lane, env_extra=job_env(), timeout=7200)),
        ("gold", lambda: offline.gold(lane, env_extra=job_env(), timeout=7200)),
        ("publish", lambda: publish(lane, "publish", timeout=3600)),
        ("finalize", lambda: finalize(lane, lane.lake.gold, lane.lake.silver)),
    )
    for name, fn in steps:
        code, seconds = fn()
        rto += seconds
        r.notes.append(f"{name} {seconds:.0f}s")
        r.require(f"{name} thoát 0 ({code})", code == 0)
        if code != 0:
            return r
    r.rto_s = round(rto, 1)
    rows = {
        "bronze": offline.count_rows(lane.lake.bronze),
        "silver": offline.count_rows(lane.lake.silver),
        "alerts": offline.count_rows(lane.lake.gold_table("alerts")),
    }
    r.notes.append(
        f"blocks {window[0]}–{window[1]}: bronze {rows['bronze']}, silver {rows['silver']}, "
        f"quarantine {offline.quarantine_reasons(lane)}, alert batch {rows['alerts']}, "
        f"alert Real-time {len(provisional)}"
    )
    r.checks = [c for c in verify(lane, lane.lake) if c.invariant in ("I1", "I2", "I4", "I5")]
    d2 = parity(lane, lane.lake, str(realtime_lake))
    r.checks.append(d2)
    r.notes.append(
        "parity: "
        + json.dumps(
            {k: v for k, v in d2.detail.items() if not isinstance(v, list)}, ensure_ascii=False
        )
    )
    r.require("I1/I2/I4/I5/D2 đã chạy (không SKIP)", all(c.status != SKIP for c in r.checks))
    r.notes.append("RTO = thời gian cả chu kỳ ingest → finalize")
    return r


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="python -m smbatch.drills_docker")
    sub = ap.add_subparsers(dest="cmd", required=True)
    run = sub.add_parser("run", help="drill chu kỳ batch trên Postgres + Cassandra")
    run.add_argument("drills", nargs="+", choices=["DD8-I5", "DD3-PG", "DD9", "DD12"])
    run.add_argument(
        "--realtime-lake",
        type=Path,
        default=REPO / "data" / "drills" / "rt-full-lake",
        help="DD12: bản sao lake Real-time (silver/transfers + gold/alerts) của seed --full",
    )
    run.add_argument("--work", type=Path, default=REPO / "data" / "drills")
    run.add_argument("--db", default=str(REPO / "simulator.db"))
    run.add_argument("--from-block", type=int, default=DEFAULT_WINDOW[0])
    run.add_argument("--to-block", type=int, default=DEFAULT_WINDOW[1])
    run.add_argument("--no-record", action="store_true")
    args = ap.parse_args(argv)
    os.environ["SMBATCH_ENV_FILE"] = ""

    bench = Bench(args.work, args.db, (args.from_block, args.to_block))
    results: list[DrillResult] = []

    def attempt(name: str, fn: Callable[[], list[DrillResult]]) -> None:
        try:
            results.extend(fn())
        except Exception as exc:  # noqa: BLE001 — ghi FAIL, không mất báo cáo
            r = DrillResult(name, "lỗi khi chạy drill")
            r.notes.append(repr(exc)[-300:])
            r.require("drill chạy hết", False)
            results.append(r)

    if "DD8-I5" in args.drills:
        attempt("DD8-I5", lambda: [bench.dd8_i5()])
    if {"DD3-PG", "DD9"} & set(args.drills):
        attempt("DD3-PG", lambda: [r for r in bench.cycle() if r.drill in args.drills])
    if "DD12" in args.drills:
        conn = sqlite3.connect(args.db)
        lo, hi = conn.execute(
            "SELECT min(block_number), max(block_number) FROM transfers"
        ).fetchone()
        conn.close()
        full = Bench(args.work, args.db, (int(lo), int(hi)))
        attempt("DD12", lambda: [dd12(full, args.realtime_lake)])

    report = args.work / f"report-docker-{datetime.now():%Y%m%d-%H%M%S}.json"
    report.write_text(
        json.dumps([r.as_dict() for r in results], indent=2, ensure_ascii=False, default=str),
        encoding="utf-8",
    )
    for r in results:
        offline._print(r)
        if not args.no_record:
            offline.append_results(DEFAULT_RESULTS, r, env_name=ENV_NAME)
    print(f"báo cáo: {report}", flush=True)
    return 0 if all(r.status == PASS for r in results) else 1


__all__ = ["FAIL", "PASS", "main"]

if __name__ == "__main__":
    sys.exit(main())
