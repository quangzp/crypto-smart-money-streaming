"""Drill dữ liệu Real-time trên stack Docker local (GĐ6: DD1, DD2, DD8).

Chạy trong WSL/Linux (cần ``setsid``/``kill -9`` và Docker), từ gốc repo::

    python -m smplatform.drills run DD1 DD2 DD8      # ~30 phút
    python -m smplatform.drills run DD2 --reuse      # dùng lại Kafka đã nạp bởi DD1

Dựng Kafka + Cassandra + Redis (``docker-compose.dev.yml``, profile ``streaming``), chạy
simulator thật trên cửa sổ 6000 block cuối, poller thật → Kafka, rồi
``smplatform.processing.streaming.pipeline`` thật ở chế độ ``AVAILABLE_NOW`` (xử lý hết Kafka rồi
dừng ⇒ so được giữa các lượt). Không chạy relay/notifier: drill không gửi Discord/Telegram.

- **DD1** ``kill -9`` poller giữa burst, chạy lại ⇒ I1: mọi bản ghi Data API của cửa sổ đều có
  trên Kafka (``transfers.v1`` + DLQ); số bản trùng do gửi lại được báo cáo (được phép).
- **DD2** làn sạch rồi làn bị ``kill -9`` driver hai lần (giữa ingest Kafka → bronze, và giữa
  ``foreachBatch`` sau khi silver đã commit, trước khi ghi gold/Cassandra) ⇒ I2 (silver, gold
  alerts duy nhất) + I3 (silver, gold Delta và các bảng Cassandra trùng dấu vân tay làn sạch).
- **DD8** đặt ``retention.ms`` ngắn cho ``transfers.v1``, giữ stream dừng trong khi Kafka xoá
  segment cũ ⇒ chạy lại ghi ``stream_offsets_skipped_total`` + log dải offset bị bỏ (không treo,
  không lặng lẽ). Phần I5 (Batching lấp chỗ trống) cần một chu kỳ batch: xem data-drills.md.

Kết quả nối vào ``Doc/drills/results.md`` (môi trường ``local-docker``) và
``<work>/report-*.json``.
"""

from __future__ import annotations

import argparse
import contextlib
import datetime as dt
import hashlib
import json
import os
import shutil
import signal
import sqlite3
import subprocess
import sys
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import httpx

REPO = Path(__file__).resolve().parents[3]
# WSL chưa bật tích hợp Docker Desktop: DOCKER=docker.exe (đường dẫn file đổi sang dạng Windows).
DOCKER = os.environ.get("DOCKER", "docker")


def _host_path(path: Path) -> str:
    if DOCKER.endswith(".exe"):
        return subprocess.run(
            ["wslpath", "-w", str(path)], capture_output=True, text=True, check=True
        ).stdout.strip()
    return str(path)


COMPOSE = [
    DOCKER, "compose", "-f", _host_path(REPO / "docker-compose.dev.yml"), "--profile", "streaming",
]  # fmt: skip
KAFKA = "localhost:9092"
REDIS_URL = "redis://localhost:6380/0"
SIM_URL = "http://localhost:8000"
CONTROL_URL = "http://localhost:8001"
TOPICS = ("transfers.v1", "transfers.v1.dlq", "market.v1")
WINDOW = 6000
ENV_NAME = "local-docker"
CASSANDRA_TABLES = {
    "alerts": ["updated_at"],
    "metric_points": [],
    "metric_entities": [],
    "entity_dump_totals": ["updated_at"],
    "wallet_transfers": [],
}
LAKE_TABLES = ("silver/transfers", "gold/metrics_1h", "gold/metrics_1d", "gold/alerts")
KEY = ("tx_hash", "log_index")
SPARK_PACKAGES = (
    "io.delta:delta-spark_2.12:3.3.2,"
    "org.apache.spark:spark-sql-kafka-0-10_2.12:{sv},"
    "com.datastax.spark:spark-cassandra-connector_2.12:3.5.1"
)


def log(msg: str) -> None:
    print(f"[{dt.datetime.now():%H:%M:%S}] {msg}", flush=True)


def sh(*cmd: str, check: bool = True, quiet: bool = False) -> str:
    out = subprocess.run(cmd, capture_output=True, text=True, check=False)
    if check and out.returncode != 0:
        raise RuntimeError(f"{' '.join(cmd)} → {out.returncode}\n{out.stdout}\n{out.stderr}")
    if not quiet and out.stderr.strip() and out.returncode != 0:
        log(out.stderr.strip()[-500:])
    return out.stdout


def wait_for(pred: Callable[[], bool], what: str, timeout: float, every: float = 1.0) -> float:
    t0 = time.monotonic()
    while time.monotonic() - t0 < timeout:
        try:
            if pred():
                return time.monotonic() - t0
        except Exception:  # noqa: BLE001 — dịch vụ chưa lên thì thử lại
            pass
        time.sleep(every)
    raise TimeoutError(f"quá {timeout:.0f}s chờ {what}")


# ---------------------------------------------------------------- tiến trình


@dataclass
class Proc:
    name: str
    cmd: list[str]
    env: dict[str, str]
    log_path: Path
    popen: subprocess.Popen | None = None

    def start(self) -> Proc:
        self.log_path.parent.mkdir(parents=True, exist_ok=True)
        fh = self.log_path.open("a", encoding="utf-8")
        fh.write(f"\n===== start {dt.datetime.now().isoformat()} =====\n")
        fh.flush()
        self.popen = subprocess.Popen(
            self.cmd,
            env=self.env,
            cwd=REPO,
            stdout=fh,
            stderr=subprocess.STDOUT,
            stdin=subprocess.DEVNULL,
            start_new_session=True,
        )
        log(f"{self.name} pid {self.popen.pid} → {self.log_path}")
        return self

    def alive(self) -> bool:
        return self.popen is not None and self.popen.poll() is None

    def kill9(self) -> None:
        """``kill -9`` cả process group (kèm JVM con của pyspark)."""
        if self.popen is None:
            return
        with contextlib.suppress(ProcessLookupError):
            os.killpg(self.popen.pid, signal.SIGKILL)
        self.popen.wait()
        log(f"{self.name}: kill -9")

    def stop(self) -> None:
        if self.alive():
            os.killpg(self.popen.pid, signal.SIGTERM)
            try:
                self.popen.wait(30)
            except subprocess.TimeoutExpired:
                self.kill9()

    def wait(self, timeout: float) -> int:
        assert self.popen is not None
        return self.popen.wait(timeout)

    def log_text(self) -> str:
        return self.log_path.read_text(encoding="utf-8", errors="replace")


# ---------------------------------------------------------------- stack


@dataclass
class Window:
    lo: int
    hi: int


def compose_up() -> None:
    log("docker compose: kafka cassandra redis")
    sh(*COMPOSE, "up", "-d", "--wait", "kafka", "cassandra", "redis")
    sh(*COMPOSE, "run", "--rm", "-T", "cassandra-init")


def kafka_topics(*args: str, check: bool = True) -> str:
    return sh(
        DOCKER, "exec", "kafka", "/opt/kafka/bin/kafka-topics.sh",
        "--bootstrap-server", "localhost:9092", *args, check=check, quiet=not check,
    )  # fmt: skip


def reset_source() -> None:
    """Xoá topic nguồn + cursor poller ⇒ Kafka chỉ chứa đúng cửa sổ drill."""
    log("reset Kafka topic + cursor poller")
    for t in TOPICS:
        kafka_topics("--delete", "--topic", t, check=False)
    wait_for(
        lambda: not set(TOPICS) & set(kafka_topics("--list").split()),
        "Kafka xoá topic",
        60,
    )
    sh(*COMPOSE, "run", "--rm", "-T", "kafka-init")
    sh(DOCKER, "exec", "smart-money-redis", "redis-cli", "-n", "0", "FLUSHDB")


def cassandra_session():
    from cassandra.cluster import Cluster

    cluster = Cluster(["localhost"], port=9042)
    return cluster, cluster.connect("smart_money")


def truncate_cassandra() -> None:
    cluster, s = cassandra_session()
    try:
        for t in CASSANDRA_TABLES:
            s.execute(f"TRUNCATE {t}", timeout=120)
    finally:
        cluster.shutdown()


def base_env() -> dict[str, str]:
    env = {
        k: v
        for k, v in os.environ.items()
        if not k.startswith(("DISCORD_", "TELEGRAM_", "MINIO_", "AWS_", "R2_", "S3A_"))
    }
    env["PYTHONPATH"] = f"{REPO / 'platform' / 'src'}:{REPO / 'simulator' / 'src'}"
    env["KAFKA_BOOTSTRAP"] = KAFKA
    env["PYTHONUNBUFFERED"] = "1"
    return env


def java_home() -> str:
    if os.environ.get("JAVA_HOME"):
        return os.environ["JAVA_HOME"]
    java = shutil.which("java")
    if not java:
        raise RuntimeError("thiếu Java 17+ (đặt JAVA_HOME)")
    return str(Path(java).resolve().parent.parent)


def spark_args(work: Path, cores: int) -> str:
    import pyspark

    return (
        f"--master local[{cores}] --driver-memory {os.environ.get('DRIVER_MEMORY', '2g')} "
        f"--packages {SPARK_PACKAGES.format(sv=pyspark.__version__)} "
        "--conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension "
        "--conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog "
        "--conf spark.sql.streaming.stateStore.providerClass="
        "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider "
        "--conf spark.cassandra.connection.host=localhost "
        "--conf spark.cassandra.connection.localDC=dc1 "
        f"--conf spark.sql.warehouse.dir={work / 'warehouse'} "
        "--conf spark.sql.session.timeZone=UTC --conf spark.ui.enabled=false "
        "--conf spark.ui.showConsoleProgress=false pyspark-shell"
    )


@dataclass
class Bench:
    work: Path
    db: Path
    speed: float
    cores: int
    # None ⇒ cả lịch sử của DB (DD12): simulator đặt head ở cuối ngay, poller kéo hết một lượt
    window_blocks: int | None = WINDOW
    max_offsets: int = 500
    window: Window = field(init=False)

    def __post_init__(self) -> None:
        conn = sqlite3.connect(self.db)
        lo, hi = conn.execute(
            "select min(block_number), max(block_number) from transfers"
        ).fetchone()
        self.seeds = sorted(
            r[0].lower() for r in conn.execute("select address from seed_addresses")
        )
        conn.close()
        self.window = Window(lo if self.window_blocks is None else hi - self.window_blocks + 1, hi)
        self.procs: list[Proc] = []

    # ---- tiến trình -------------------------------------------------------
    def _proc(self, name: str, cmd: list[str], env: dict[str, str], lane: str) -> Proc:
        p = Proc(name, cmd, env, self.work / lane / f"{name}.log")
        self.procs.append(p)
        return p

    def simulator(self, lane: str) -> Proc:
        env = base_env() | {
            "SIM_DB_PATH": str(self.db),
            "SIM_SPEED": str(self.speed),
            "SIM_START_AT": "max" if self.window_blocks is None else str(self.window.lo),
            "SIM_SEED_FILE": str(REPO / "config" / "seed_addresses.yaml"),
        }
        p = self._proc("simulator", [sys.executable, "-m", "simulator.server"], env, lane).start()
        wait_for(lambda: httpx.get(f"{SIM_URL}/v1/head", timeout=2).is_success, "simulator", 120)
        return p

    def poller(self, lane: str) -> Proc:
        env = base_env() | {
            "DATA_API_URL": SIM_URL,
            "REDIS_URL": REDIS_URL,
            "START_BLOCK": str(self.window.lo),
            "POLL_INTERVAL_S": "2",
            "METRICS_PORT": "9108",
        }
        cmd = [sys.executable, "-m", "smplatform.ingestion.poller"]
        return self._proc("poller", cmd, env, lane).start()

    def stream(self, lane: str, **extra: str) -> Proc:
        root = self.work / lane
        env = (
            base_env()
            | {
                "JAVA_HOME": java_home(),
                "PYSPARK_PYTHON": sys.executable,
                "PYSPARK_DRIVER_PYTHON": sys.executable,
                "PYSPARK_SUBMIT_ARGS": spark_args(self.work, self.cores),
                "SINK": "cassandra",
                "LAKE_ROOT": str(root / "lake"),
                "CHECKPOINT_ROOT": str(root / "checkpoints"),
                "SHUFFLE_PARTITIONS": str(self.cores),
                "AVAILABLE_NOW": "1",
                "MAX_OFFSETS_PER_TRIGGER": str(self.max_offsets),
                "METRICS_PORT": "9109",
                "STREAM_METRICS_PORT": "9109",
            }
            | extra
        )
        cmd = [sys.executable, "-m", "smplatform.processing.streaming.pipeline"]
        return self._proc("stream", cmd, env, lane).start()

    def stop_all(self) -> None:
        for p in reversed(self.procs):
            p.stop()
        self.procs.clear()

    # ---- trạng thái -------------------------------------------------------
    def head(self) -> int:
        return int(httpx.get(f"{SIM_URL}/v1/head", timeout=5).json()["head_block"])

    def poller_caught_up(self, poller: Proc) -> bool:
        """Head đã tới cuối cửa sổ và poller vừa xong hai vòng không còn bản ghi mới."""
        if self.head() < self.window.hi:
            return False
        tail = [ln for ln in poller.log_text().splitlines() if "vòng poll:" in ln][-2:]
        return len(tail) == 2 and all("'valid': 0, 'rejected': 0" in ln for ln in tail)

    def expected_keys(self) -> set[str]:
        """Ground truth: hỏi thẳng Data API (head = cuối cửa sổ) từng ví seed, không qua poller."""
        keys: set[str] = set()
        with httpx.Client(base_url=SIM_URL, timeout=30) as c:
            for addr in self.seeds:
                frm = self.window.lo
                while True:
                    r = c.get(
                        "/v1/transfers",
                        params={
                            "address": addr,
                            "from_block": frm,
                            "to_block": self.window.hi,
                            "limit": 1000,
                        },
                    )
                    if r.status_code == 422:
                        break
                    r.raise_for_status()
                    body = r.json()
                    keys.update(f"{t['tx_hash']}:{t['log_index']}" for t in body["transfers"])
                    if body.get("next_cursor") is None:
                        break
                    frm = int(body["next_cursor"])
        return keys

    # ---- chụp kết quả -----------------------------------------------------
    def fingerprint_lake(self, lane: str) -> dict[str, Any]:
        out = self.work / lane / "lake-fingerprint.json"
        env = base_env() | {
            "JAVA_HOME": java_home(),
            "PYSPARK_PYTHON": sys.executable,
            "PYSPARK_DRIVER_PYTHON": sys.executable,
            "PYSPARK_SUBMIT_ARGS": spark_args(self.work, self.cores),
        }
        cmd = [
            sys.executable, "-m", "smplatform.drills", "fingerprint-lake",
            str(self.work / lane / "lake"), "--out", str(out),
        ]  # fmt: skip
        with (self.work / lane / "fingerprint.log").open("w", encoding="utf-8") as fh:
            subprocess.run(cmd, env=env, cwd=REPO, stdout=fh, stderr=subprocess.STDOUT, check=True)
        return json.loads(out.read_text(encoding="utf-8"))

    def snapshot(self, lane: str) -> dict[str, Any]:
        snap = {"lake": self.fingerprint_lake(lane), "cassandra": fingerprint_cassandra()}
        (self.work / lane / "snapshot.json").write_text(json.dumps(snap, indent=2), "utf-8")
        return snap


# ---------------------------------------------------------------- dấu vân tay


def _digest(rows: Iterator[str]) -> str:
    h = hashlib.sha256()
    for r in rows:
        h.update(r.encode())
        h.update(b"\n")
    return h.hexdigest()


def _canon(v: Any) -> Any:
    if isinstance(v, float):
        return repr(v)
    if isinstance(v, (dt.datetime, dt.date)):
        return v.isoformat()
    if hasattr(v, "isoformat"):
        return v.isoformat()
    return v if isinstance(v, (int, str, bool, type(None))) else str(v)


def fingerprint_cassandra() -> dict[str, dict[str, Any]]:
    cluster, s = cassandra_session()
    out: dict[str, dict[str, Any]] = {}
    try:
        for table, drop in CASSANDRA_TABLES.items():
            rows = []
            for r in s.execute(f"SELECT * FROM {table}", timeout=120):
                d = {k: _canon(v) for k, v in r._asdict().items() if k not in drop}
                rows.append(json.dumps(d, sort_keys=True, default=str))
            rows.sort()
            out[table] = {"rows": len(rows), "sha256": _digest(iter(rows))}
    finally:
        cluster.shutdown()
    return out


def fingerprint_lake_main(lake: str, out: Path) -> None:
    from pyspark.sql import functions as F

    from smplatform.processing.common.io import spark_session, table_exists

    spark = spark_session("drill-fingerprint")
    result: dict[str, Any] = {}
    for name in LAKE_TABLES:
        path = f"{lake}/{name}"
        if not table_exists(spark, path):
            result[name] = {"rows": 0, "sha256": None, "missing": True}
            continue
        df = spark.read.format("delta").load(path)
        cols = sorted(c for c in df.columns if c != "updated_at")
        rows = sorted(
            json.dumps({c: _canon(r[c]) for c in cols}, sort_keys=True, default=str)
            for r in df.select(*cols).toLocalIterator()
        )
        info: dict[str, Any] = {"rows": len(rows), "sha256": _digest(iter(rows))}
        if set(KEY) <= set(df.columns) and name != "gold/metrics_1h" and name != "gold/metrics_1d":
            info["distinct_keys"] = df.select(*KEY).distinct().count()
        if name == "silver/transfers":
            info["keys"] = sorted(
                f"{r.tx_hash}:{r.log_index}" for r in df.select(*KEY).toLocalIterator()
            )
        result[name] = info
    del F
    out.write_text(json.dumps(result), encoding="utf-8")
    spark.stop()


def kafka_keys(topic: str) -> tuple[int, set[str]]:
    """(số bản ghi, tập khoá ``tx_hash:log_index``) của cả topic, offset đầu → high watermark."""
    from confluent_kafka import Consumer, TopicPartition

    c = Consumer(
        {
            "bootstrap.servers": KAFKA,
            "group.id": f"drill-{time.time_ns()}",
            "enable.auto.commit": False,
        }
    )
    try:
        parts = c.list_topics(topic, timeout=10).topics[topic].partitions
        tps, end = [], {}
        for p in parts:
            lo, hi = c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
            if hi > lo:
                tps.append(TopicPartition(topic, p, lo))
                end[p] = hi
        c.assign(tps)
        n, keys, done = 0, set(), set()
        while len(done) < len(end):
            msg = c.poll(5)
            if msg is None:
                break
            if msg.error():
                continue
            v = json.loads(msg.value())
            raw = v.get("raw", v)
            keys.add(f"{raw.get('tx_hash')}:{raw.get('log_index')}")
            n += 1
            if msg.offset() + 1 >= end[msg.partition()]:
                done.add(msg.partition())
        return n, keys
    finally:
        c.close()


def compare(a: dict[str, Any], b: dict[str, Any]) -> list[str]:
    """Các bảng có dấu vân tay khác nhau giữa hai snapshot."""
    diff = []
    for side in ("lake", "cassandra"):
        for t, info in a[side].items():
            other = b[side].get(t, {})
            if (info.get("rows"), info.get("sha256")) != (other.get("rows"), other.get("sha256")):
                diff.append(f"{side}:{t} {info.get('rows')}≠{other.get('rows')}")
    return diff


# ---------------------------------------------------------------- drill


@dataclass
class DrillResult:
    drill: str
    checks: list[dict[str, Any]] = field(default_factory=list)
    info: dict[str, Any] = field(default_factory=dict)
    rto_s: float | None = None

    def require(self, name: str, ok: bool, detail: Any = "") -> None:
        self.checks.append({"check": name, "ok": bool(ok), "detail": detail})
        log(f"{self.drill} {'PASS' if ok else 'FAIL'} {name}: {detail}")

    @property
    def status(self) -> str:
        return "PASS" if self.checks and all(c["ok"] for c in self.checks) else "FAIL"


class Drills:
    def __init__(self, bench: Bench) -> None:
        self.b = bench
        self.baseline: dict[str, Any] | None = None

    def load_kafka(self, lane: str, kill_at: float | None, expect: bool = True) -> dict[str, Any]:
        """Simulator + poller nạp cửa sổ vào Kafka; ``kill_at`` ∈ (0,1) ⇒ ``kill -9`` poller."""
        reset_source()
        b = self.b
        sim = b.simulator(lane)
        httpx.post(f"{CONTROL_URL}/control/speed", json={"speed": b.speed}, timeout=5)
        poller = b.poller(lane)
        info: dict[str, Any] = {}
        if kill_at is not None:
            target = b.window.lo + int(kill_at * WINDOW)
            wait_for(lambda: b.head() >= target, "head tới điểm giết poller", 600, 0.5)
            wait_for(
                lambda: "vòng poll:" in poller.log_text() or b.head() >= target + 200,
                "poller đang chạy",
                120,
                0.5,
            )
            info["killed_at_head"] = b.head()
            poller.kill9()
            time.sleep(5)
            t0 = time.monotonic()
            poller = b.poller(lane)
            info["restart_s"] = round(time.monotonic() - t0, 2)
        info["catch_up_s"] = round(
            wait_for(lambda: b.poller_caught_up(poller), "poller bắt kịp head", 7200, 2), 1
        )
        poller.stop()
        info["expected"] = b.expected_keys() if expect else set()
        sim.stop()
        return info

    def run_stream(self, lane: str, kill_when: list[Callable[[Path], bool]]) -> tuple[int, float]:
        """Chạy stream ``AVAILABLE_NOW`` tới khi xong; ``kill -9`` mỗi lần một điều kiện đúng."""
        root = self.b.work / lane
        t_total = time.monotonic()
        for cond in kill_when:
            p = self.b.stream(lane)
            wait_for(
                lambda c=cond, q=p: c(root / "lake") or not q.alive(), "điểm giết stream", 1800, 0.2
            )
            if not p.alive():
                raise RuntimeError(f"stream {lane} kết thúc trước điểm giết — xem {p.log_path}")
            p.kill9()
        t_recover = time.monotonic()
        p = self.b.stream(lane)
        code = p.wait(4 * 3600)
        self.b.procs.remove(p)
        log(f"stream {lane} thoát {code} sau {time.monotonic() - t_total:.0f}s")
        return code, time.monotonic() - t_recover

    def fresh_lane(self, lane: str) -> Path:
        root = self.b.work / lane
        shutil.rmtree(root, ignore_errors=True)
        root.mkdir(parents=True)
        truncate_cassandra()
        return root

    # ---- DD1 -------------------------------------------------------------
    def dd1(self) -> DrillResult:
        r = DrillResult("DD1")
        info = self.load_kafka("dd1", kill_at=0.4)
        expected = info.pop("expected")
        n_valid, valid = kafka_keys("transfers.v1")
        n_dlq, dlq = kafka_keys("transfers.v1.dlq")
        got = valid | dlq
        missing = expected - got
        r.info = info | {
            "expected": len(expected),
            "kafka_valid_records": n_valid,
            "kafka_valid_distinct": len(valid),
            "kafka_dlq": n_dlq,
            "duplicates": n_valid - len(valid),
        }
        r.require("I1 Data API ⊆ Kafka (valid + DLQ)", not missing, f"thiếu {len(missing)}")
        r.require("không có khoá lạ", not (got - expected), f"lạ {len(got - expected)}")
        r.rto_s = info["catch_up_s"]
        self.kafka_valid = valid
        return r

    # ---- DD2 -------------------------------------------------------------
    def ensure_baseline(self, reuse: bool) -> dict[str, Any]:
        snap = self.b.work / "rt-baseline" / "snapshot.json"
        if reuse and snap.exists():
            self.baseline = json.loads(snap.read_text("utf-8"))
            return self.baseline
        self.fresh_lane("rt-baseline")
        code, _ = self.run_stream("rt-baseline", [])
        if code != 0:
            raise RuntimeError("làn baseline Real-time lỗi")
        self.baseline = self.b.snapshot("rt-baseline")
        return self.baseline

    def dd2(self, reuse: bool) -> DrillResult:
        r = DrillResult("DD2")
        base = self.ensure_baseline(reuse)
        self.fresh_lane("dd2")

        def bronze_started(lake: Path) -> bool:
            return (lake / "bronze/transfers/_delta_log/00000000000000000001.json").exists()

        def silver_committed(lake: Path) -> bool:
            return (lake / "silver/transfers/_delta_log/00000000000000000000.json").exists()

        code, rto = self.run_stream("dd2", [bronze_started, silver_committed])
        r.rto_s = round(rto, 1)
        r.require("stream chạy lại thoát 0", code == 0, code)
        snap = self.b.snapshot("dd2")
        silver = snap["lake"]["silver/transfers"]
        alerts = snap["lake"]["gold/alerts"]
        r.require(
            "I2 silver duy nhất", silver["rows"] == silver.get("distinct_keys"), silver["rows"]
        )
        r.require(
            "I2 gold alerts duy nhất", alerts["rows"] == alerts.get("distinct_keys"), alerts["rows"]
        )
        valid = getattr(self, "kafka_valid", None)
        if valid is not None:
            lost = valid - set(silver.get("keys", []))
            r.info["kafka_valid_not_in_silver"] = len(lost)
        diff = compare(base, snap)
        r.require("I3 lake + Cassandra identical với làn sạch", not diff, diff or "identical")
        r.info |= {
            "silver_rows": silver["rows"],
            "alerts": alerts["rows"],
            "cassandra": {t: v["rows"] for t, v in snap["cassandra"].items()},
        }
        base_silver = base["lake"]["silver/transfers"]
        r.info["baseline_silver_rows"] = base_silver["rows"]
        return r

    # ---- DD8 -------------------------------------------------------------
    def dd8(self) -> DrillResult:
        """Stream dừng lâu hơn retention: offset bị xoá trước khi stream đọc tới."""
        r = DrillResult("DD8")
        lane = "dd8"
        self.fresh_lane(lane)
        reset_source()
        b = self.b
        sim = b.simulator(lane)
        poller = b.poller(lane)
        half = b.window.lo + WINDOW // 2
        wait_for(lambda: b.head() >= half, "head tới nửa cửa sổ", 600, 0.5)
        # Lượt stream đầu đọc nửa đầu rồi dừng (AVAILABLE_NOW).
        code1, _ = self.run_stream(lane, [])
        r.require("lượt stream đầu thoát 0", code1 == 0, code1)
        r.info["kafka_records_first_run"] = kafka_keys("transfers.v1")[0]
        # Kafka 4: đổi config topic qua kafka-configs.sh (kafka-topics --alter bỏ --config).
        topic_config("retention.ms=1000,segment.ms=1000")
        try:
            wait_for(lambda: b.poller_caught_up(poller), "poller nạp hết cửa sổ", 1800, 2)
            poller.stop()
            sim.stop()
            # Broker xoá segment hết hạn mỗi log.retention.check.interval.ms (mặc định 5 phút).
            wait_for(lambda: _log_start_moved("transfers.v1"), "Kafka xoá segment cũ", 900, 5)
        finally:
            topic_config("retention.ms=604800000", delete="segment.ms")
        n_left, _ = kafka_keys("transfers.v1")
        r.info["kafka_records_left"] = n_left
        t0 = time.monotonic()
        code2, _ = self.run_stream(lane, [])
        r.rto_s = round(time.monotonic() - t0, 1)
        text = (b.work / lane / "stream.log").read_text("utf-8", errors="replace")
        skipped = [ln for ln in text.splitlines() if "offset Kafka bị bỏ" in ln]
        r.require("stream chạy tiếp sau khi mất offset (thoát 0)", code2 == 0, code2)
        r.require("log báo dải offset bị bỏ", bool(skipped), skipped[-1][-200:] if skipped else "")
        r.info["skipped_log"] = skipped[-3:]
        return r


def topic_config(add: str, delete: str | None = None, topic: str = "transfers.v1") -> None:
    args = ["--add-config", add] + (["--delete-config", delete] if delete else [])
    sh(
        DOCKER, "exec", "kafka", "/opt/kafka/bin/kafka-configs.sh",
        "--bootstrap-server", "localhost:9092", "--alter", "--entity-type", "topics",
        "--entity-name", topic, *args,
    )  # fmt: skip


def kafka_topic_size(topic: str = "transfers.v1") -> int:
    from confluent_kafka import Consumer, TopicPartition

    c = Consumer({"bootstrap.servers": KAFKA, "group.id": f"drill-{time.time_ns()}"})
    try:
        parts = c.list_topics(topic, timeout=10).topics[topic].partitions
        wm = [c.get_watermark_offsets(TopicPartition(topic, p), timeout=10) for p in parts]
        return sum(hi - lo for lo, hi in wm)
    finally:
        c.close()


def _log_start_moved(topic: str) -> bool:
    """Kafka đã xoá ít nhất một segment (log-start offset > 0 ở một partition)."""
    from confluent_kafka import Consumer, TopicPartition

    c = Consumer({"bootstrap.servers": KAFKA, "group.id": f"drill-{time.time_ns()}"})
    try:
        parts = c.list_topics(topic, timeout=10).topics[topic].partitions
        wm = [c.get_watermark_offsets(TopicPartition(topic, p), timeout=10) for p in parts]
        return any(lo > 0 for lo, _ in wm)
    finally:
        c.close()


# ---------------------------------------------------------------- kết quả


TITLES = {
    "DD1": "kill -9 poller giữa burst rồi chạy lại",
    "DD2": "kill -9 driver stream hai lần (giữa ingest; sau commit silver, trước gold)",
    "DD8": "phần Real-time: stream dừng lâu hơn retention transfers.v1 (I5 chạy riêng)",
}


def append_results(results: list[DrillResult], path: Path) -> None:
    """Cùng định dạng dòng với ``smbatch.drills`` (bảng ``Doc/drills/results.md``)."""
    now = dt.datetime.now().strftime("%Y-%m-%d %H:%M")
    lines = []
    for r in results:
        failed = [c["check"] for c in r.checks if not c["ok"]]
        passed = len(r.checks) - len(failed)
        info = ", ".join(
            f"{k} {v}"
            for k, v in r.info.items()
            if isinstance(v, (int, float, str)) and k != "error"
        )
        notes = [TITLES.get(r.drill, r.drill), info, f"{passed} kiểm PASS"]
        if failed:
            notes.append("FAIL: " + ", ".join(failed))
        rto = "-" if r.rto_s is None else r.rto_s
        text = "; ".join(n for n in notes if n).replace("|", "/")
        lines.append(f"| {now} | {ENV_NAME} | {r.drill} | {r.status} | {rto} | {text} |\n")
    with path.open("a", encoding="utf-8") as fh:
        fh.writelines(lines)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="python -m smplatform.drills")
    sub = ap.add_subparsers(dest="cmd", required=True)
    run = sub.add_parser("run", help="chạy drill Real-time trên stack Docker local")
    run.add_argument("drills", nargs="*", default=["DD1", "DD2", "DD8"])
    run.add_argument("--work", type=Path, default=Path.home() / ".cache/smart-money/drills")
    run.add_argument("--db", type=Path, default=REPO / "simulator.db")
    run.add_argument("--speed", type=float, default=100.0, help="block/giây của simulator")
    run.add_argument("--cores", type=int, default=4)
    run.add_argument("--reuse", action="store_true", help="dùng lại Kafka + làn baseline cũ")
    run.add_argument("--no-record", action="store_true", help="không ghi results.md")
    seed = sub.add_parser(
        "seed", help="nạp Kafka sạch + stream ⇒ Cassandra có alert provisional (cho DD9 batch)"
    )
    fp = sub.add_parser("fingerprint-lake", help="(nội bộ) dấu vân tay các bảng Delta")
    fp.add_argument("lake")
    fp.add_argument("--out", type=Path, required=True)
    seed.add_argument("--full", action="store_true", help="cả lịch sử DB thay vì 6000 block cuối")
    seed.add_argument("--max-offsets", type=int, default=500, help="MAX_OFFSETS_PER_TRIGGER")
    for p in (seed,):
        p.add_argument("--work", type=Path, default=Path.home() / ".cache/smart-money/drills")
        p.add_argument("--db", type=Path, default=REPO / "simulator.db")
        p.add_argument("--speed", type=float, default=100.0)
        p.add_argument("--cores", type=int, default=4)
    args = ap.parse_args(argv)

    if args.cmd == "fingerprint-lake":
        fingerprint_lake_main(args.lake, args.out)
        return 0

    args.work.mkdir(parents=True, exist_ok=True)
    compose_up()
    full = args.cmd == "seed" and args.full
    bench = Bench(
        args.work,
        args.db.resolve(),
        args.speed,
        args.cores,
        window_blocks=None if full else WINDOW,
        max_offsets=args.max_offsets if args.cmd == "seed" else 500,
    )
    log(f"cửa sổ {bench.window.lo}–{bench.window.hi}, {len(bench.seeds)} ví seed")
    drills = Drills(bench)
    if args.cmd == "seed":
        try:
            lane = "rt-full" if full else "rt-seed"
            info = drills.load_kafka(f"{lane}-load", kill_at=None, expect=False)
            size = kafka_topic_size()
            log(f"seed: poller nạp xong sau {info['catch_up_s']}s, Kafka {size} bản ghi")
            drills.fresh_lane(lane)
            code, seconds = drills.run_stream(lane, [])
            log(f"seed: stream xử lý xong sau {seconds:.0f}s")
        finally:
            bench.stop_all()
        alerts = fingerprint_cassandra()["alerts"]["rows"]
        log(f"seed: stream thoát {code}, Cassandra có {alerts} alert provisional")
        return 0 if code == 0 and alerts > 0 else 1
    wanted = [d.upper() for d in args.drills]
    results: list[DrillResult] = []

    def attempt(name: str, fn: Callable[[], DrillResult]) -> None:
        """Drill lỗi giữa chừng ⇒ ghi FAIL kèm lỗi rồi chạy drill sau (không mất báo cáo)."""
        try:
            results.append(fn())
        except Exception as exc:  # noqa: BLE001
            log(f"{name} lỗi: {exc!r}")
            r = DrillResult(name, info={"error": repr(exc)[-500:]})
            r.require("drill chạy hết", False, repr(exc)[-200:])
            results.append(r)
        finally:
            bench.stop_all()

    if "DD1" in wanted:
        attempt("DD1", drills.dd1)
    elif "DD2" in wanted and not args.reuse:
        drills.load_kafka("load", kill_at=None)
    if "DD2" in wanted:
        attempt("DD2", lambda: drills.dd2(args.reuse))
    if "DD8" in wanted:
        attempt("DD8", drills.dd8)
    report = args.work / f"report-{dt.datetime.now():%Y%m%d-%H%M%S}.json"
    report.write_text(
        json.dumps(
            [
                {"drill": r.drill, "status": r.status, "rto_s": r.rto_s, "checks": r.checks,
                 "info": r.info}
                for r in results
            ],
            indent=2,
            default=str,
        ),
        encoding="utf-8",
    )  # fmt: skip
    if not args.no_record:
        append_results(results, REPO / "Doc" / "drills" / "results.md")
    for r in results:
        log(f"{r.drill}: {r.status} (RTO {r.rto_s})")
    log(f"báo cáo: {report}")
    return 0 if all(r.status == "PASS" for r in results) else 1


if __name__ == "__main__":
    sys.exit(main())
