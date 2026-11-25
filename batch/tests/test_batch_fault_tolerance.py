"""GĐ3 chịu lỗi dữ liệu — luồng Batching đúng dưới lỗi.

- D7 một writer/bảng: advisory lock Postgres chặn job thứ hai, tự nhả khi tiến trình chết.
- D6 cổng chất lượng: lượt silver quarantine vượt ngưỡng ⇒ ``BLOCKED``; chạy lại không lách được;
  chỉ mở bằng ``--accept-quarantine`` có ghi chú; gold tự từ chối chạy khi cổng đóng.
- D5 snapshot gold: ``finalize`` dùng ``through_ts`` của silver mà gold đã đọc, không rút lại nhầm
  alert về sau lúc gold chạy.
- Chu kỳ: runner dừng ở bước lỗi đầu, retry lỗi tạm thời, không retry cổng; DAG khớp runner.
- R2: timeout/retry cho delta-rs và S3A; conditional PUT thay unsafe rename khi bật.
"""

from __future__ import annotations

import ast
import json
from pathlib import Path

import pyarrow as pa
import pytest
from deltalake import write_deltalake
from test_finalize import T0, THROUGH, _scenario, _write_lake

from smbatch import lakelock, pipeline
from smbatch.gold import manifest
from smbatch.gold.finalize import finalize
from smbatch.ingest.bronze import storage_options_from_env
from smbatch.rules import quality_gate
from smbatch.rules.quality_gate import BLOCKED, PASS, RunTotals
from smbatch.rules.quarantine_monitor import QualityAlert, QuarantineThresholds
from smbatch.serve.cassandra import MemoryServingStore
from smbatch.spark import s3a_retry_conf
from smbatch.verify.cli import main as verify_main

REPO_ROOT = Path(__file__).parents[2]

# --------------------------------------------------------------------------- D7 khoá ghi


@pytest.fixture()
def pg_connect(monkeypatch):
    from smbatch.postgres import connect

    try:
        connect().close()
    except Exception as exc:  # noqa: BLE001
        pytest.skip(f"Postgres không khả dụng: {exc}")
    monkeypatch.setenv("LAKE_WRITER_LOCK", "1")
    return connect


def test_second_writer_on_same_table_is_rejected(pg_connect):
    with lakelock.lake_writer("s3://lake/silver", connect=pg_connect):
        # s3a:// cùng bảng ⇒ cùng khoá
        with (
            pytest.raises(lakelock.LakeBusy),
            lakelock.lake_writer("s3a://lake/silver/", connect=pg_connect),
        ):
            pass
        with lakelock.lake_writer("s3://lake/gold", connect=pg_connect):
            pass  # bảng khác không bị chặn
    with lakelock.lake_writer("s3://lake/silver", connect=pg_connect):
        pass  # đã nhả


def test_busy_job_exits_with_retryable_code(pg_connect):
    ran = []
    with lakelock.lake_writer("s3://lake/gold", connect=pg_connect):
        code = lakelock.run_exclusive(["s3://lake/gold"], lambda: ran.append(1) or 0)
    assert code == lakelock.EXIT_LAKE_BUSY
    assert ran == [], "job không được chạy khi bảng bận"


def test_lock_released_when_holder_dies(pg_connect):
    holder = pg_connect()
    holder.autocommit = True
    holder.execute("SELECT pg_advisory_lock(%s)", (lakelock.lock_key("s3://lake/bronze"),))
    with (
        pytest.raises(lakelock.LakeBusy),
        lakelock.lake_writer("s3://lake/bronze", connect=pg_connect),
    ):
        pass
    holder.close()  # tiến trình giữ khoá chết ⇒ session đóng ⇒ Postgres nhả khoá
    with lakelock.lake_writer("s3://lake/bronze", connect=pg_connect):
        pass


# --------------------------------------------------------------------------- D6 cổng chất lượng

ALERT = QualityAlert("quarantine_ratio", 0.4, 0.05, None, {"invalid_json": 4})


def _totals(rows: int, bad: int) -> RunTotals:
    totals = RunTotals()
    totals.add(rows, {"invalid_json": bad} if bad else {})
    return totals


def test_gate_blocks_until_accepted_and_rerun_cannot_bypass(tmp_path):
    uri = str(tmp_path / "quality_runs")
    assert quality_gate.is_open(quality_gate.latest(uri)), "silver mới: không có gì để chặn"

    quality_gate.record_run(uri, _totals(100, 0), [], now=1)
    assert quality_gate.latest(uri)["status"] == PASS

    quality_gate.record_run(uri, _totals(6, 4), [ALERT], now=2)
    assert not quality_gate.is_open(quality_gate.latest(uri))
    assert verify_main(["gate", "--quality-uri", uri]) == quality_gate.EXIT_QUALITY_GATE

    # chạy lại silver không có dữ liệu mới ⇒ không ghi dòng ⇒ vẫn chặn
    assert quality_gate.record_run(uri, RunTotals(), [], now=3) is None
    assert quality_gate.latest(uri)["status"] == BLOCKED

    assert verify_main(["gate", "--quality-uri", uri, "--accept-quarantine"]) == 2, "thiếu --note"
    note = "nguồn thêm field mới, đã xác nhận với nhóm"
    assert verify_main(["gate", "--quality-uri", uri, "--accept-quarantine", "--note", note]) == 0
    accepted = quality_gate.latest(uri)
    assert (accepted["status"], accepted["note"], accepted["quarantined"]) == ("ACCEPTED", note, 4)
    assert verify_main(["gate", "--quality-uri", uri]) == 0

    quality_gate.record_run(uri, _totals(6, 4), [ALERT], now=4)  # lỗi mới ⇒ đóng lại
    assert verify_main(["gate", "--quality-uri", uri]) == quality_gate.EXIT_QUALITY_GATE
    assert [r["status"] for r in quality_gate.read_runs(uri)] == [
        PASS,
        BLOCKED,
        "ACCEPTED",
        BLOCKED,
    ]


def test_gold_refuses_to_run_behind_closed_gate(tmp_path):
    from smbatch.gold.job import main as gold_main

    uri = str(tmp_path / "quality_runs")
    quality_gate.record_run(uri, _totals(6, 4), [ALERT], now=1)
    code = gold_main(
        ["--silver-uri", str(tmp_path / "silver"), "--gold-uri", str(tmp_path / "gold")]
        + ["--quality-uri", uri]
    )
    assert code == quality_gate.EXIT_QUALITY_GATE
    assert not (tmp_path / "gold").exists(), "gold không được ghi gì"


def test_silver_run_with_broken_source_closes_gate(spark, tmp_path):
    from smbatch.rules.quality import PRICES_SCHEMA
    from smbatch.silver.job import close_quality_run
    from smbatch.silver.sink import make_batch_writer

    good = (REPO_ROOT / "config" / "synthetic_stream.jsonl").read_text("utf-8").splitlines()
    payloads = [(line,) for line in good] + [(f'{{"broken": {i}',) for i in range(10)]
    thresholds = QuarantineThresholds(min_records=1)
    totals = RunTotals()
    writer = make_batch_writer(
        spark,
        str(tmp_path / "silver"),
        str(tmp_path / "quarantine"),
        spark.createDataFrame([], PRICES_SCHEMA),
        thresholds,
        totals,
    )
    writer(spark.createDataFrame(payloads, "payload string"), 0)
    assert (totals.rows, totals.quarantined) == (16, 10)

    uri = str(tmp_path / "quality_runs")
    assert close_quality_run(uri, totals, thresholds) == 0, "silver đúng ⇒ không tự thoát lỗi"
    record = quality_gate.latest(uri)
    assert record["status"] == BLOCKED
    assert sum(json.loads(record["by_reason"]).values()) == 10
    assert verify_main(["gate", "--quality-uri", uri]) == quality_gate.EXIT_QUALITY_GATE


# --------------------------------------------------------------------------- D5 snapshot gold


def test_finalize_uses_the_silver_snapshot_gold_read(tmp_path):
    gold, provisional = _scenario()
    paths = _write_lake(tmp_path, gold)
    manifest.write(paths.gold, manifest.Manifest("gold-1", 0, T0, THROUGH, {"alerts": 0}))
    # silver tiến thêm SAU lúc gold chạy: giao dịch mới mà gold chưa xét
    late_ts = THROUGH + 500
    write_deltalake(
        paths.silver,
        pa.table({"dedup_key": ["0xlater:0"], "block_time": pa.array([late_ts], pa.int64())}),
        mode="append",
    )
    later = next(p for p in provisional if p["tx_hash"] == "0xlater")
    later["ts"] = late_ts - 400  # > through_ts của gold, ≤ max silver hiện tại

    store = MemoryServingStore(provisional)
    stats = finalize(store, paths.gold, paths.silver, "run-1")
    assert stats.through_ts == THROUGH, "through_ts theo snapshot gold, không theo silver mới"
    assert store.watermark()["through_ts"] == THROUGH
    finals = {k[2]: v for k, v in store.final.items()}
    assert "0xlater" not in finals, "gold chưa xét ⇒ còn provisional, không bị rút lại nhầm"
    assert stats.provisional_pending == 1


def test_manifest_pins_table_versions(tmp_path):
    gold_uri = str(tmp_path / "gold")
    table = pa.table({"alert_id": ["a:0"]})
    write_deltalake(f"{gold_uri}/alerts", table)  # v0
    manifest.write(gold_uri, manifest.Manifest("r1", 3, 10, 20, {"alerts": 0}))
    write_deltalake(f"{gold_uri}/alerts", pa.table({"alert_id": ["b:0"]}), mode="append")  # v1
    snapshot = manifest.read_latest(gold_uri)
    assert (snapshot.run_id, snapshot.silver_version, snapshot.silver_max_ts) == ("r1", 3, 20)
    pinned = manifest.open_table(gold_uri, "alerts", snapshot).to_pyarrow_dataset().to_table()
    assert pinned["alert_id"].to_pylist() == ["a:0"], "đọc AS OF version trong manifest"
    latest = manifest.open_table(gold_uri, "alerts", None).to_pyarrow_dataset().to_table()
    assert sorted(latest["alert_id"].to_pylist()) == ["a:0", "b:0"]
    assert manifest.read_latest(str(tmp_path / "chưa-có")) is None

    # máy chạy gold lượt sau có đồng hồ chậm hơn ⇒ "mới nhất" vẫn theo thứ tự append
    manifest.write(gold_uri, manifest.Manifest("r2", 4, 10, 30, {"alerts": 1}, created_at=5))
    assert manifest.read_latest(gold_uri).run_id == "r2"


# --------------------------------------------------------------------------- chu kỳ + DAG


def test_runner_stops_at_first_failure_and_retries_transient_errors():
    codes = {"silver": [1, 0], "gold": [2, 2]}
    calls: list[str] = []

    def execute(cmd: list[str]) -> int:
        name = next(s.name for s in pipeline.STEPS if s.command()[2:] == cmd[2:])
        calls.append(name)
        return codes.get(name, [0]).pop(0) if codes.get(name) else 0

    code, failed = pipeline.run(pipeline.STEPS, retries=1, execute=execute, sleep=lambda _: None)
    assert (code, failed) == (2, "gold")
    assert calls == ["prices", "ingest", "bronze", "silver", "silver", "gate", "gold", "gold"]
    assert "publish" not in calls, "không chạy tiếp sau bước lỗi"


def test_runner_does_not_retry_closed_gate():
    calls: list[str] = []

    def execute(cmd: list[str]) -> int:
        calls.append(cmd[-1])
        return quality_gate.EXIT_QUALITY_GATE if cmd[-1] == "gate" else 0

    steps = pipeline.select(pipeline.STEPS, "silver", "gold")
    code, failed = pipeline.run(steps, retries=3, execute=execute, sleep=lambda _: None)
    assert (code, failed) == (quality_gate.EXIT_QUALITY_GATE, "gate")
    assert calls.count("gate") == 1
    with pytest.raises(ValueError):
        pipeline.select(pipeline.STEPS, "không-có")


def test_airflow_dag_matches_pipeline_steps():
    """DAG không import được smbatch ⇒ chép danh sách bước; hai bên phải giống hệt."""
    source = (REPO_ROOT / "platform" / "dags" / "smart_money_batch.py").read_text("utf-8")
    tree = ast.parse(source)
    dag_steps = next(
        ast.literal_eval(node.value)
        for node in ast.walk(tree)
        if isinstance(node, ast.Assign) and getattr(node.targets[0], "id", None) == "STEPS"
    )
    assert [(n, m, list(a), w) for n, m, a, w in dag_steps] == [
        (s.name, s.module, list(s.args), s.writes_lake) for s in pipeline.STEPS
    ]
    assert "max_active_runs=1" in source
    assert 'pool="lake_writer" if writes_lake' in source


# --------------------------------------------------------------------------- R2 retry/timeout


def test_object_store_options_retry_and_conditional_put():
    env = {"MINIO_ENDPOINT": "https://acct.r2.cloudflarestorage.com"}
    options = storage_options_from_env(env)
    assert options["max_retries"] == "10" and options["retry_timeout"] == "300s"
    assert options["timeout"] == "120s" and options["connect_timeout"] == "10s"
    assert options["AWS_S3_ALLOW_UNSAFE_RENAME"] == "true"

    safe = storage_options_from_env(
        {**env, "LAKE_CONDITIONAL_PUT": "etag", "LAKE_MAX_RETRIES": "3"}
    )
    assert safe["conditional_put"] == "etag"
    assert "AWS_S3_ALLOW_UNSAFE_RENAME" not in safe, "có conditional PUT ⇒ bỏ unsafe rename"
    assert safe["max_retries"] == "3"


def test_s3a_retry_conf():
    conf = dict(s3a_retry_conf({"S3A_RETRY_LIMIT": "4"}))
    assert conf["spark.hadoop.fs.s3a.retry.limit"] == "4"
    assert conf["spark.hadoop.fs.s3a.attempts.maximum"] == "10"
    assert conf["spark.hadoop.fs.s3a.connection.timeout"] == "120000"
