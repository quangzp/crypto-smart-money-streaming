"""Drill dữ liệu GĐ6 chạy offline (không cần Docker): tiêm lỗi thật, chấm PASS/FAIL bằng bất biến.

Mỗi *làn* (lane) là một lake riêng dưới ``--work``, đi đúng đường của luồng Batching::

    simulator.db ─► Data API v3 (simulator thật, trong tiến trình)
                 ─► proxy lỗi (``simulator.faultproxy``)       ← tiêm lỗi nguồn
                 ─► BatchIngestWorker + DataApiClient (retry, breaker) ─► raw zone
                 ─► bronze (cùng cách ``BronzeLoader.load_range``)
                 ─► ``python -m smbatch.silver.job`` / ``smbatch.gold.job`` (Spark, tiến trình con
                    — giết được giữa chừng như ``kill -9``)
                 ─► ``smbatch.verify``: I1 (dải, ingest↔bronze, bronze↔silver+quarantine), I2, I3

Làn ``baseline`` chạy sạch; drill so dấu vân tay silver + gold của mình với baseline (I3) — một
cửa sổ nhỏ của dữ liệu thật trong ``simulator.db``.

Thay cho Postgres: ``InMemoryRangeStore`` (cùng ngữ nghĩa ``RangeStore``) và khoá ghi tắt
(``LAKE_WRITER_LOCK=0``) — drill cần Postgres / Kafka / Cassandra (DD1, DD2, DD8, DD9, DD12; kill
ingest/bronze_loader/publish trong DD3) chạy trên stack Docker, xem ``Doc/drills/data-drills.md``.

    python -m smbatch.drills run                    # mọi drill offline
    python -m smbatch.drills run DD4 DD10 --reuse   # dùng lại baseline đã có
"""

from __future__ import annotations

import argparse
import json
import os
import random
import shutil
import subprocess
import sys
import time
from collections import Counter
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path

import pyarrow.compute as pc
from deltalake import write_deltalake

from smbatch.ingest.bronze import bronze_rows_from_page, write_bronze
from smbatch.ingest.ranges import InMemoryRangeStore
from smbatch.ingest.rawzone import RawZone
from smbatch.rules import quality_gate
from smbatch.verify import sources
from smbatch.verify.cli import LakePaths, compare_reports, gold_fingerprints, run_checks
from smbatch.verify.invariants import (
    FAIL,
    PASS,
    SKIP,
    CheckResult,
    IngestRange,
    check_ingest_vs_bronze,
    check_range_coverage,
    compare_fingerprints,
    fingerprint,
)

REPO = Path(__file__).resolve().parents[3]
DEFAULT_WINDOW = (26176250, 26182249)  # 6000 block cuối, ~3,6k transfer, có alert FUND_MM → CEX
DEFAULT_RESULTS = REPO / "Doc" / "drills" / "results.md"
ENV_NAME = "local-offline"


# --------------------------------------------------------------------------- làn (một lake)


@dataclass
class Lane:
    root: Path

    def __post_init__(self) -> None:
        self.root.mkdir(parents=True, exist_ok=True)

    def path(self, name: str) -> str:
        return str(self.root / name)

    @property
    def lake(self) -> LakePaths:
        return LakePaths(*(self.path(n) for n in ("bronze", "silver", "quarantine", "gold")))

    def log(self, name: str) -> Path:
        return self.root / f"{name}.log"


@dataclass
class Ingested:
    ranges: list[IngestRange]
    stats: dict
    proxy: dict = field(default_factory=dict)


@contextmanager
def data_api(db_path: str, to_block: int, faults: dict | None, page_size: int) -> Iterator:
    """``DataApiClient`` của batch → proxy lỗi → simulator thật, tất cả trong tiến trình."""
    import httpx
    from fastapi.testclient import TestClient

    from simulator.faultproxy import Faults, create_proxy_app
    from simulator.server.app import create_data_app, create_state
    from smbatch.ingest.api import DataApiClient

    state = create_state(db_path)
    state.clock.set_speed(1e-9)  # đứng yên: head không trôi giữa hai lần gọi
    state.clock.seek(to_block + 2)
    upstream = httpx.ASGITransport(app=create_data_app(state))
    app = create_proxy_app("http://simulator", transport=upstream)
    app.state.proxy.configure(Faults(**(faults or {})))
    with TestClient(app) as client:
        yield DataApiClient("http://testserver", client=client, page_size=page_size), app


def ingest(
    lane: Lane,
    db_path: str,
    window: tuple[int, int],
    range_size: int,
    page_limit: int,
    faults: dict | None = None,
) -> Ingested:
    from smbatch.ingest.batch_ingest import BatchIngestWorker

    lo, hi = window
    store = InMemoryRangeStore(lo, range_size)
    with data_api(db_path, hi, faults, page_limit) as (api, app):
        worker = BatchIngestWorker(
            api,
            store,
            RawZone(lane.path("raw")),
            confirmations=api.head_block_v3() - hi,
            page_limit=page_limit,
        )
        stats = worker.run_once().as_dict()
        proxy = dict(app.state.proxy.stats)
    ranges = [
        IngestRange(start, entry["to_block"], entry["status"], entry["rows"])
        for start, entry in sorted(store.ranges.items())
    ]
    return Ingested(ranges, stats, proxy)


def load_bronze(
    lane: Lane, ranges: list[IngestRange], order_seed: int | None = None, repeat: int = 0
) -> dict[int, int]:
    """Raw → bronze, mỗi dải một commit như ``BronzeLoader.load_range``.

    ``order_seed`` nạp các dải lệch thứ tự; ``repeat`` nạp lại ``repeat`` dải đầu lần nữa (loader
    chết sau khi ghi bronze, trước khi ghi ``bronze_loads`` ⇒ dải được nạp lại).
    """
    raw = RawZone(lane.path("raw"))
    todo = [r for r in ranges if r.status == "done"]
    if order_seed is not None:
        random.Random(order_seed).shuffle(todo)
    loaded: dict[int, int] = {}
    for item in [*todo, *todo[:repeat]]:
        rows: list[dict] = []
        for page_no, path in enumerate(raw.list_pages(item.from_block, item.to_block)):
            text = raw.read_page_text(path)
            rows.extend(bronze_rows_from_page(text, item.from_block, item.to_block, page_no))
        loaded[item.from_block] = write_bronze(rows, lane.lake.bronze)
    return loaded


def write_prices(lane: Lane, drop: tuple[str, str] | None = None) -> None:
    """``prices_daily`` từ ``data/price_cache.json`` (không gọi Binance); bỏ cặp ``drop``."""
    from smbatch.ingest.prices import PriceTable, load_cache
    from smbatch.prices.job import build_price_rows
    from smbatch.prices.job import write_prices as write_table

    rows = build_price_rows(PriceTable(load_cache(REPO / "data" / "price_cache.json")))
    if drop is not None:
        rows = [r for r in rows if (r["token_symbol"], r["date"]) != drop]
    write_table(rows, lane.path("prices"))


# ------------------------------------------------------------------- job Spark (tiến trình con)


def _job_env() -> dict[str, str]:
    env = {
        k: v
        for k, v in os.environ.items()
        if not k.startswith(("MINIO_", "AWS_", "S3A_", "LAKE_", "R2_"))
    }
    env.update(
        SMBATCH_ENV_FILE="",  # không nạp .env (key R2) — drill chỉ ghi lake local
        LAKE_WRITER_LOCK="0",
        PYTHONIOENCODING="utf-8",
        SPARK_UI_ENABLED="false",
    )
    # Windows dev: winutils + jar Delta có sẵn ở ~/.smbatch (scripts/setup-spark-windows.ps1) —
    # như batch/tests/conftest.py; thiếu thì Spark tải jar qua mạng (Maven có thể chặn).
    home = Path.home() / ".smbatch"
    hadoop = home / "hadoop-3.3.6"
    if sys.platform == "win32" and hadoop.is_dir():
        env.setdefault("HADOOP_HOME", str(hadoop))
        env["PATH"] = str(hadoop / "bin") + os.pathsep + env.get("PATH", "")
    if sys.platform == "win32" and (home / "delta-jars").is_dir():
        env.setdefault("SPARK_DELTA_JARS", str(home / "delta-jars"))
    return env


def _kill_tree(proc: subprocess.Popen) -> None:
    """Như ``kill -9`` cả job: tiến trình Python lẫn JVM Spark con."""
    if os.name == "nt":
        subprocess.run(
            ["taskkill", "/F", "/T", "/PID", str(proc.pid)], capture_output=True, check=False
        )
    else:
        proc.kill()
    proc.wait()


def run_job(
    lane: Lane,
    name: str,
    module: str,
    args: list[str],
    kill_when: Callable[[], bool] | None = None,
    timeout: float = 1800,
    env_extra: dict[str, str] | None = None,
) -> tuple[int | str, float]:
    """Chạy ``python -m module``; trả về (mã thoát | ``"killed"``, giây)."""
    started = time.monotonic()
    with lane.log(name).open("w", encoding="utf-8") as log:
        proc = subprocess.Popen(
            [sys.executable, "-m", module, *args],
            cwd=REPO,
            env={**_job_env(), **(env_extra or {})},
            stdout=log,
            stderr=subprocess.STDOUT,
        )
        while proc.poll() is None:
            if kill_when is not None and kill_when():
                _kill_tree(proc)
                return "killed", time.monotonic() - started
            if time.monotonic() - started > timeout:
                _kill_tree(proc)
                raise TimeoutError(f"{module} quá {timeout}s — xem {lane.log(name)}")
            time.sleep(0.2)
    return proc.returncode, time.monotonic() - started


def silver(lane: Lane, name: str = "silver", max_files: int | None = None, **kw):
    args = [
        "--source-format", "delta",
        "--source-uri", lane.lake.bronze,
        "--silver-uri", lane.lake.silver,
        "--quarantine-uri", lane.lake.quarantine,
        "--checkpoint-uri", lane.path("checkpoint"),
        "--quality-uri", lane.path("quality_runs"),
        "--prices-uri", lane.path("prices"),
        "--config", str(REPO / "config" / "gold.yaml"),
        "--available-now",
    ]  # fmt: skip
    if max_files:
        args += ["--max-files-per-trigger", str(max_files)]
    return run_job(lane, name, "smbatch.silver.job", args, **kw)


def gold(lane: Lane, name: str = "gold", **kw):
    args = [
        "--silver-uri", lane.lake.silver,
        "--gold-uri", lane.lake.gold,
        "--quality-uri", lane.path("quality_runs"),
        "--registry", str(REPO / "config" / "seed_addresses.yaml"),
        "--manual-labels", str(REPO / "config" / "manual_labels.yaml"),
        "--config", str(REPO / "config" / "gold.yaml"),
    ]  # fmt: skip
    return run_job(lane, name, "smbatch.gold.job", args, **kw)


def commits(uri: str) -> int:
    log = Path(uri) / "_delta_log"
    return len(list(log.glob("*.json"))) if log.is_dir() else 0


def reset_silver(lane: Lane) -> None:
    """Dựng lại silver (``Doc/DR.md`` mục 7): xoá silver, checkpoint, quarantine, quality_runs."""
    for name in ("silver", "checkpoint", "quarantine", "quality_runs"):
        shutil.rmtree(lane.path(name), ignore_errors=True)


# --------------------------------------------------------------------------- chấm điểm


def snapshot(lane: Lane) -> dict[str, dict]:
    """Dấu vân tay silver + ba bảng gold (I3)."""
    out = gold_fingerprints(lane.lake)
    table = sources.read_delta(lane.lake.silver)
    if table is not None:
        out["silver"] = fingerprint(table, ["dedup_key"], "date")
    return out


def compare(baseline: dict[str, dict], got: dict[str, dict]) -> list[CheckResult]:
    results = compare_reports(
        {k: v for k, v in baseline.items() if k != "silver"},
        {k: v for k, v in got.items() if k != "silver"},
    )
    if "silver" in baseline and "silver" in got:
        results.append(compare_fingerprints("silver_identical", baseline["silver"], got["silver"]))
    else:
        results.append(CheckResult("I3", "silver_identical", FAIL, {"reason": "thiếu silver"}))
    return results


def lane_checks(lane: Lane, ingested: Ingested | None, loaded: dict[int, int] | None):
    """I1 (dải liền, ingest = bronze, bronze = silver + quarantine), I2 (silver + gold duy nhất)."""
    results = [r for r in run_checks(lane.lake) if r.status != SKIP]
    if ingested is not None:
        results.append(check_range_coverage(ingested.ranges, ingested.ranges[0].from_block))
        bronze = sources.read_delta(lane.lake.bronze)
        counts = sources.bronze_counts_by_range(bronze) if bronze is not None else {}
        done = {r.from_block: r.rows for r in ingested.ranges if r.status == "done"}
        results.append(check_ingest_vs_bronze(done, loaded or {}, counts))
    return results


def quarantine_reasons(lane: Lane) -> dict[str, int]:
    table = sources.read_delta(lane.lake.quarantine, ["reason"])
    return dict(Counter(table.column("reason").to_pylist())) if table is not None else {}


def count_rows(uri: str) -> int:
    table = sources.read_delta(uri, ["payload"] if uri.endswith("bronze") else None)
    return table.num_rows if table is not None else 0


@dataclass
class DrillResult:
    drill: str
    title: str
    checks: list[CheckResult] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)
    rto_s: float | None = None
    expect: list[tuple[str, bool]] = field(default_factory=list)

    def require(self, what: str, ok: bool) -> None:
        self.expect.append((what, bool(ok)))

    @property
    def status(self) -> str:
        failed = [c for c in self.checks if c.status == FAIL] + [e for e in self.expect if not e[1]]
        return FAIL if failed else PASS

    def as_dict(self) -> dict:
        return {
            "drill": self.drill,
            "title": self.title,
            "status": self.status,
            "rto_s": self.rto_s,
            "notes": self.notes,
            "expect": [{"what": w, "ok": ok} for w, ok in self.expect],
            "checks": [
                {"invariant": c.invariant, "name": c.name, "status": c.status, "detail": c.detail}
                for c in self.checks
            ],
        }


# --------------------------------------------------------------------------- các drill


@dataclass
class Bench:
    work: Path
    db_path: str
    window: tuple[int, int] = DEFAULT_WINDOW
    reuse: bool = False
    baseline: dict[str, dict] = field(default_factory=dict)
    baseline_rows: dict[str, int] = field(default_factory=dict)

    def lane(self, name: str, fresh: bool = True) -> Lane:
        root = self.work / name
        if fresh and root.exists():
            shutil.rmtree(root)
        return Lane(root)

    def full_lane(
        self,
        name: str,
        range_size: int = 500,
        page_limit: int = 500,
        faults: dict | None = None,
        max_files: int | None = None,
        order_seed: int | None = None,
        repeat: int = 0,
    ) -> tuple[Lane, Ingested, dict[int, int], list]:
        lane = self.lane(name)
        write_prices(lane)
        ingested = ingest(lane, self.db_path, self.window, range_size, page_limit, faults)
        loaded = load_bronze(lane, ingested.ranges, order_seed, repeat)
        runs = [silver(lane, max_files=max_files), gold(lane)]
        return lane, ingested, loaded, runs

    def ensure_baseline(self) -> DrillResult:
        result = DrillResult("baseline", "làn sạch (không lỗi)")
        lane = Lane(self.work / "baseline")
        report = lane.root / "snapshot.json"
        if self.reuse and report.exists():
            doc = json.loads(report.read_text("utf-8"))
            self.baseline, self.baseline_rows = doc["snapshot"], doc["rows"]
            result.notes.append("dùng lại baseline đã có")
            return result
        lane, ingested, loaded, runs = self.full_lane("baseline")
        result.require(f"silver, gold thoát 0 {runs}", [r[0] for r in runs] == [0, 0])
        result.checks = lane_checks(lane, ingested, loaded)
        self.baseline = snapshot(lane)
        self.baseline_rows = {
            "bronze": count_rows(lane.lake.bronze),
            "silver": count_rows(lane.lake.silver),
            "alerts": count_rows(lane.lake.gold_table("alerts")),
        }
        result.require("có alert gold", self.baseline_rows["alerts"] > 0)
        result.notes.append(
            f"cửa sổ {self.window[0]}–{self.window[1]}: {ingested.stats['transfers_fetched']} "
            f"transfer, {ingested.stats['pages']} trang, silver {self.baseline_rows['silver']}, "
            f"alert {self.baseline_rows['alerts']}, quarantine {quarantine_reasons(lane)}"
        )
        report.write_text(
            json.dumps({"snapshot": self.baseline, "rows": self.baseline_rows}), "utf-8"
        )
        return result

    def _identical(self, result: DrillResult, lane: Lane, ingested, loaded) -> None:
        result.checks = lane_checks(lane, ingested, loaded) + compare(self.baseline, snapshot(lane))

    # DD3 — kill job batch giữa chừng rồi chạy lại
    def dd3(self) -> DrillResult:
        result = DrillResult("DD3", "kill -9 job silver và gold giữa chừng, chạy lại")
        base = Lane(self.work / "baseline")
        lane = self.lane("dd3")
        write_prices(lane)
        shutil.copytree(base.lake.bronze, lane.lake.bronze)
        silver_uri = lane.lake.silver
        code, _ = silver(
            lane, "silver-killed", max_files=1, kill_when=lambda: commits(silver_uri) >= 2
        )
        result.notes.append(f"silver bị giết sau {commits(silver_uri)} commit silver (code {code})")
        result.require("silver thật sự bị giết giữa chừng", code == "killed")
        rerun, seconds = silver(lane, "silver-rerun")
        result.require("silver chạy lại thoát 0", rerun == 0)
        alerts_uri = lane.lake.gold_table("alerts")
        code, _ = gold(lane, "gold-killed", kill_when=lambda: commits(alerts_uri) >= 1)
        manifest_written = commits(lane.path("gold/_manifest")) > 0
        result.notes.append(
            f"gold bị giết sau khi ghi alerts (code {code}), manifest đã ghi: {manifest_written}"
        )
        result.require(
            "gold bị giết trước khi ghi manifest", code == "killed" and not manifest_written
        )
        rerun_gold, gold_seconds = gold(lane, "gold-rerun")
        result.require("gold chạy lại thoát 0", rerun_gold == 0)
        result.rto_s = round(seconds + gold_seconds, 1)
        result.notes.append("RTO = thời gian chạy lại silver + gold")
        self._identical(result, lane, None, None)
        result.notes.append("kill ingest / bronze_loader / publish: cần Postgres (stack Docker)")
        return result

    # DD4 — nguồn gửi trùng (bản ghi + trang), chập chờn 5xx, loader nạp lại một dải
    def dd4(self) -> DrillResult:
        result = DrillResult("DD4", "nguồn gửi trùng bản ghi + trang, lỗi 500, nạp lại dải")
        faults = {"duplicate_rate": 0.2, "replay_rate": 0.3, "error_rate": 0.15, "seed": 4}
        # trang nhỏ ⇒ mỗi dải nhiều trang ⇒ có trang mang cursor để gửi lại
        lane, ingested, loaded, runs = self.full_lane(
            "dd4", page_limit=100, faults=faults, repeat=1
        )
        result.require("proxy thật sự gửi lại trang", ingested.proxy.get("replayed_pages", 0) > 0)
        result.require(f"silver, gold thoát 0 {runs}", [r[0] for r in runs] == [0, 0])
        bronze = count_rows(lane.lake.bronze)
        result.notes.append(
            f"proxy {ingested.proxy}; bronze {bronze} dòng (sạch {self.baseline_rows['bronze']})"
        )
        result.require("bronze có bản trùng", bronze > self.baseline_rows["bronze"])
        self._identical(result, lane, ingested, loaded)
        return result

    # DD5 — lệch thứ tự: trong trang và giữa các dải
    def dd5(self) -> DrillResult:
        result = DrillResult("DD5", "bản ghi lệch thứ tự trong trang + dải nạp lệch thứ tự")
        lane, ingested, loaded, runs = self.full_lane(
            "dd5", faults={"reorder": True, "seed": 5}, order_seed=5
        )
        result.require(f"silver, gold thoát 0 {runs}", [r[0] for r in runs] == [0, 0])
        result.notes.append(f"proxy {ingested.proxy}")
        self._identical(result, lane, ingested, loaded)
        result.notes.append("trễ quá watermark là chuyện của Real-time: test GĐ4 + DD5 trên Docker")
        return result

    # DD6 — schema drift 20%
    def dd6(self) -> DrillResult:
        result = DrillResult("DD6", "nguồn thêm field lạ cho 20% bản ghi")
        lane = self.lane("dd6")
        write_prices(lane)
        ingested = ingest(lane, self.db_path, self.window, 500, 500, {"drift_rate": 0.2, "seed": 6})
        loaded = load_bronze(lane, ingested.ranges)
        code, _ = silver(lane)
        result.require("silver thoát 0 (lỗi dữ liệu không làm job chết)", code == 0)
        reasons = quarantine_reasons(lane)
        drifted = ingested.proxy.get("drifted", 0)
        result.notes.append(f"proxy {ingested.proxy}; quarantine {reasons}")
        result.require(
            "mọi bản bị drift vào quarantine với lý do unexpected_field",
            reasons.get("unexpected_field") == drifted > 0,
        )
        gate = quality_gate.latest(lane.path("quality_runs"))
        result.require("cổng chất lượng BLOCKED", gate is not None and gate["status"] == "BLOCKED")
        code, _ = gold(lane)
        result.require("gold từ chối chạy (thoát 3)", code == quality_gate.EXIT_QUALITY_GATE)
        result.require("gold không ghi gì", not Path(lane.lake.gold).exists())
        result.checks = lane_checks(lane, ingested, loaded)
        return result

    # DD7 — bảng giá thiếu một ngày ⇒ sửa giá ⇒ dựng lại silver
    def dd7(self) -> DrillResult:
        result = DrillResult("DD7", "bảng giá thiếu một ngày ETH ⇒ sửa giá ⇒ dựng lại silver")
        base = Lane(self.work / "baseline")
        silver_table = sources.read_delta(base.lake.silver, ["token_symbol", "date"])
        eth = silver_table.filter(pc.equal(silver_table["token_symbol"], "ETH"))
        day = Counter(eth.column("date").to_pylist()).most_common(1)[0][0]
        lane = self.lane("dd7")
        write_prices(lane, drop=("ETH", day))
        shutil.copytree(base.lake.bronze, lane.lake.bronze)
        code, _ = silver(lane, "silver-missing-price")
        reasons = quarantine_reasons(lane)
        result.notes.append(f"thiếu giá ETH ngày {day}: quarantine {reasons}")
        result.require("silver thoát 0", code == 0)
        result.require(
            "transfer ETH ngày đó vào quarantine missing_price", reasons.get("missing_price", 0) > 0
        )
        result.checks = [c for c in lane_checks(lane, None, None) if c.invariant == "I1"]
        started = time.monotonic()
        write_prices(lane)
        reset_silver(lane)
        shutil.rmtree(lane.lake.gold, ignore_errors=True)
        runs = [silver(lane, "silver-rebuilt")[0], gold(lane)[0]]
        result.rto_s = round(time.monotonic() - started, 1)
        result.require(f"dựng lại silver + gold thoát 0 {runs}", runs == [0, 0])
        result.require(
            "hết missing_price sau khi sửa giá", "missing_price" not in quarantine_reasons(lane)
        )
        result.checks += lane_checks(lane, None, None) + compare(self.baseline, snapshot(lane))
        return result

    # DD10 — ghi đè nhầm gold + xoá thư mục bảng
    def dd10(self) -> DrillResult:
        from smbatch import recover

        result = DrillResult("DD10", "ghi đè nhầm gold, rồi xoá thư mục một bảng gold")
        base = Lane(self.work / "baseline")
        lane = self.lane("dd10")
        for name in ("prices", "silver", "quality_runs", "gold"):
            shutil.copytree(base.path(name), lane.path(name))
        alerts = lane.lake.gold_table("alerts")
        write_deltalake(
            alerts,
            sources.read_delta(alerts).slice(0, 1),
            mode="overwrite",
            partition_by=["date"],
        )
        broken = compare(self.baseline, snapshot(lane))
        result.require("sự cố làm gold khác baseline", any(c.status == FAIL for c in broken))
        started = time.monotonic()
        restored = recover.restore_gold(lane.lake.gold)
        restore_s = time.monotonic() - started
        result.notes.append(
            f"restore-gold về manifest {restored['manifest']} trong {restore_s:.2f}s"
        )
        result.checks = compare(self.baseline, snapshot(lane))

        shutil.rmtree(lane.lake.gold_table("netflow"))
        code = recover.main(["restore-gold", "--gold-uri", lane.lake.gold])
        result.require("thư mục bị xoá ⇒ recover báo phải dựng lại (thoát 2)", code == 2)
        rebuilt, rebuild_s = gold(lane, "gold-rebuild")
        result.require("dựng lại gold từ silver thoát 0", rebuilt == 0)
        result.notes.append(f"xoá gold/netflow ⇒ dựng lại bằng job gold trong {rebuild_s:.0f}s")
        result.checks += compare(self.baseline, snapshot(lane))
        result.rto_s = round(restore_s + rebuild_s, 1)
        return result

    # DD11 — cùng cửa sổ, cắt dải / trang / lô khác nhau (giả lập tốc độ phát 10×–400×)
    def dd11(self) -> DrillResult:
        result = DrillResult("DD11", "cùng cửa sổ, cỡ dải / trang / micro-batch khác nhau")
        for name, range_size, page_limit, max_files in (
            ("dd11-slow", 250, 200, 2),
            ("dd11-mid", 1000, 1000, 4),
            ("dd11-fast", 2000, 5000, None),
        ):
            lane, ingested, loaded, runs = self.full_lane(
                name, range_size, page_limit, max_files=max_files
            )
            result.require(f"{name}: silver, gold thoát 0 {runs}", [r[0] for r in runs] == [0, 0])
            result.notes.append(
                f"{name}: dải {range_size} block, trang {page_limit}, "
                f"{ingested.stats['pages']} trang, maxFilesPerTrigger {max_files or 'tất cả'}, "
                f"{commits(lane.lake.silver)} commit silver"
            )
            for check in lane_checks(lane, ingested, loaded) + compare(
                self.baseline, snapshot(lane)
            ):
                result.checks.append(
                    CheckResult(check.invariant, f"{name}:{check.name}", check.status, check.detail)
                )
        return result


OFFLINE = ("DD3", "DD4", "DD5", "DD6", "DD7", "DD10", "DD11")


def append_results(path: Path, result: DrillResult, env_name: str = ENV_NAME) -> None:
    if not path.exists():
        header = "| Thời điểm | Môi trường | Drill | Kết quả | RTO (s) | Ghi chú |"
        path.write_text(f"# Kết quả diễn tập lỗi\n\n{header}\n|---|---|---|---|---|---|\n", "utf-8")
    failed = [f"{c.invariant} {c.name}" for c in result.checks if c.status == FAIL]
    failed += [f"kỳ vọng: {w}" for w, ok in result.expect if not ok]
    passed = sum(c.status == PASS for c in result.checks)
    notes = [result.title, *result.notes, f"{passed} kiểm PASS"]
    if failed:
        notes.append("FAIL: " + ", ".join(failed))
    line = "| {} | {} | {} | {} | {} | {} |\n".format(
        datetime.now().strftime("%Y-%m-%d %H:%M"),
        env_name,
        result.drill,
        result.status,
        "-" if result.rto_s is None else result.rto_s,
        "; ".join(notes).replace("|", "/"),
    )
    with path.open("a", encoding="utf-8") as out:
        out.write(line)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="smbatch.drills", description=__doc__.split("\n")[0])
    sub = parser.add_subparsers(dest="cmd", required=True)
    run = sub.add_parser("run", help="chạy drill offline (mặc định: tất cả)")
    run.add_argument("drills", nargs="*", default=list(OFFLINE))
    run.add_argument("--work", default=str(REPO / "data" / "drills"))
    run.add_argument("--db", default=str(REPO / "simulator.db"))
    run.add_argument("--from-block", type=int, default=DEFAULT_WINDOW[0])
    run.add_argument("--to-block", type=int, default=DEFAULT_WINDOW[1])
    run.add_argument("--reuse", action="store_true", help="dùng lại baseline đã chạy")
    run.add_argument("--results", default=str(DEFAULT_RESULTS))
    run.add_argument("--no-record", action="store_true", help="không ghi results.md")
    args = parser.parse_args(argv)
    # lệnh khôi phục gọi trong tiến trình (DD10) cũng chỉ ghi lake local, không khoá Postgres
    os.environ["LAKE_WRITER_LOCK"] = "0"
    os.environ["SMBATCH_ENV_FILE"] = ""

    unknown = [d for d in args.drills if d.upper() not in OFFLINE]
    if unknown:
        parser.error(f"drill không chạy offline được: {unknown} (offline: {', '.join(OFFLINE)})")
    bench = Bench(Path(args.work), args.db, (args.from_block, args.to_block), args.reuse)
    reports = []
    baseline = bench.ensure_baseline()
    _print(baseline)
    if baseline.status != PASS:
        return 1
    reports.append(baseline.as_dict())
    for drill in args.drills:
        result = getattr(bench, drill.lower())()
        _print(result)
        reports.append(result.as_dict())
        if not args.no_record:
            append_results(Path(args.results), result)
    stamp = datetime.now().strftime("%Y%m%dT%H%M%S")
    out = Path(args.work) / f"report-{stamp}.json"
    out.write_text(json.dumps(reports, ensure_ascii=False, indent=2), "utf-8")
    print(f"báo cáo: {out}")
    return 0 if all(r["status"] == PASS for r in reports) else 1


def _print(result: DrillResult) -> None:
    print(f"\n== {result.drill} {result.status} — {result.title} (RTO {result.rto_s}s)", flush=True)
    for note in result.notes:
        print(f"   · {note}")
    for what, ok in result.expect:
        print(f"   {'PASS' if ok else 'FAIL'} kỳ vọng: {what}")
    for check in result.checks:
        detail = json.dumps(check.detail, default=str, ensure_ascii=False)[:160]
        print(f"   {check.status} {check.invariant} {check.name} {detail}")
    sys.stdout.flush()


if __name__ == "__main__":
    sys.exit(main())
