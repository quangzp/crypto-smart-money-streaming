"""GĐ1 chịu lỗi dữ liệu: bộ kiểm bất biến chạy trên bảng thật.

- Spark: silver job thật trên bronze có bản trùng + bản hỏng ⇒ I1/I2 PASS (khóa quarantine của
  bộ kiểm khớp ``sha2`` của Spark); xóa một dòng silver ⇒ I1 FAIL chỉ đúng dòng đó.
- delta-rs: CLI ``fingerprint`` + ``compare`` bắt được gold bị sửa (I3).
- Postgres (fixture ``pg``, skip khi không có): dải ingest + ``bronze_loads`` + kho phục vụ ⇒
  I1 dải liền mạch, I4 bắt hạ cấp, I5 bắt ``provisional`` chưa đối soát.
"""

from __future__ import annotations

import json

import pyarrow as pa
import pytest
from deltalake import DeltaTable, write_deltalake
from test_reconcile import _alert
from test_silver_from_bronze import DAY, _run, _seed_bronze

from smbatch.ingest.bronze_loader import DDL as BRONZE_LOADS_DDL
from smbatch.ingest.prices import PriceTable
from smbatch.ingest.ranges import DDL as RANGES_DDL
from smbatch.prices.job import build_price_rows, write_prices
from smbatch.serve.store import ALERTS, ensure_store, upsert_rows
from smbatch.verify.cli import LakePaths, main, run_checks
from smbatch.verify.invariants import FAIL, PASS, SKIP


def _by_name(results) -> dict:
    return {r.name: r for r in results}


@pytest.fixture()
def lake(tmp_path):
    p = {n: (tmp_path / n).as_posix() for n in ("bronze", "silver", "checkpoint", "quarantine")}
    p["prices"] = (tmp_path / "prices").as_posix()
    p["gold"] = (tmp_path / "gold").as_posix()
    write_prices(build_price_rows(PriceTable({"USDT": {DAY: 1.0}})), p["prices"])
    return p


def _paths(lake) -> LakePaths:
    return LakePaths(lake["bronze"], lake["silver"], lake["quarantine"], lake["gold"])


def test_checks_pass_after_real_silver_job_then_catch_lost_row(spark, lake) -> None:
    _seed_bronze(lake["bronze"])
    _run(
        spark,
        lake["bronze"],
        lake["silver"],
        lake["checkpoint"],
        lake["quarantine"],
        lake["prices"],
    )

    results = _by_name(run_checks(_paths(lake)))
    accounted = results["bronze_accounted"]
    assert accounted.status == PASS, accounted.detail
    assert (accounted.detail["in_silver"], accounted.detail["in_quarantine"]) == (4, 1)
    assert results["silver_unique"].status == PASS
    assert results["range_coverage"].status == SKIP  # không có Postgres

    lost = "0x" + f"{2:064x}" + ":0"  # _raw(2, ...) — log_index mặc định 0
    DeltaTable(lake["silver"]).delete(f"dedup_key = '{lost}'")
    accounted = _by_name(run_checks(_paths(lake)))["bronze_accounted"]
    assert accounted.status == FAIL
    assert accounted.detail["missing"] == [lost]


def _write_gold_alerts(gold: str, value_usd: float) -> None:
    table = pa.table(
        {
            "alert_id": ["0xa:0", "0xb:0"],
            "date": ["2026-10-01", "2026-10-02"],
            "signal_state": ["final", "final"],
            "value_usd": [5_000_000.0, value_usd],
        }
    )
    write_deltalake(f"{gold}/alerts", table, mode="overwrite", partition_by=["date"])


def test_cli_fingerprint_and_compare(lake, tmp_path, capsys) -> None:
    _write_gold_alerts(lake["gold"], 2_000_000.0)
    lake_args = ["--gold-uri", lake["gold"]]
    before, after = tmp_path / "before.json", tmp_path / "after.json"
    assert main(["fingerprint", *lake_args, "--out", str(before)]) == 0
    assert set(json.loads(before.read_text())["alerts"]) == {"2026-10-01", "2026-10-02"}

    assert main(["fingerprint", *lake_args, "--out", str(after)]) == 0
    assert main(["compare", str(before), str(after)]) == 0, "chạy lại không đổi ⇒ identical"

    _write_gold_alerts(lake["gold"], 2_500_000.0)  # "job lỗi" ghi đè sai một ngày
    assert main(["fingerprint", *lake_args, "--out", str(after)]) == 0
    assert main(["compare", str(before), str(after)]) == 1
    assert "2026-10-02" in capsys.readouterr().out


def test_cli_check_without_anything_only_skips(lake, tmp_path) -> None:
    report = tmp_path / "checks.json"
    args = ["check", "--no-postgres", "--serving", "none", "--report", str(report)]
    args += ["--bronze-uri", lake["bronze"], "--silver-uri", lake["silver"]]
    args += ["--quarantine-uri", lake["quarantine"], "--gold-uri", lake["gold"]]
    assert main(args) == 0
    assert {r["status"] for r in json.loads(report.read_text())} == {SKIP}


def test_postgres_checks_catch_gap_downgrade_and_unreconciled(pg, lake) -> None:
    with pg.cursor() as cur:
        cur.execute(RANGES_DDL)
        cur.execute(BRONZE_LOADS_DDL)
        cur.execute("INSERT INTO ingest_streams VALUES ('s', 100)")
        for a, b, rows in ((100, 199, 2), (200, 299, 1), (400, 499, 0)):  # hở 300–399
            cur.execute(
                "INSERT INTO ingest_ranges (stream, from_block, to_block, status, owner,"
                " lease_expires_at, rows) VALUES ('s', %s, %s, 'done', 'w', 0, %s)",
                (a, b, rows),
            )
        cur.execute("INSERT INTO bronze_loads VALUES ('s', 100, 199, 1, 2)")
    pg.commit()
    write_deltalake(
        lake["silver"],
        pa.table({"dedup_key": ["0xa:0"], "block_time": pa.array([1_000], pa.int64())}),
    )
    write_deltalake(
        f"{lake['gold']}/alerts",
        pa.table({"alert_id": ["0xa:0", "0xb:0"], "signal_state": ["final", "retracted"]}),
    )
    ensure_store(pg)
    upsert_rows(
        pg,
        ALERTS,
        [
            _alert("0xa:0", "final", block_time=500),
            _alert(
                "0xb:0", "provisional", block_time=600
            ),  # gold đã rút lại ⇒ hạ cấp/chưa cập nhật
            _alert("0xc:0", "provisional", block_time=900),  # đã chốt tới 1000 mà chưa đối soát
            _alert("0xd:0", "provisional", block_time=1_500),  # mới hơn through_ts ⇒ bình thường
        ],
    )

    results = _by_name(run_checks(_paths(lake), pg, stream="s"))
    coverage = results["range_coverage"]
    assert coverage.status == FAIL
    assert coverage.detail["gaps"] == [(300, 399)]
    assert results["ingest_vs_bronze"].detail["pending_load"] == 2
    served = results["served_matches_gold"]
    assert served.status == FAIL
    assert served.detail["downgraded"] == ["0xb:0"]
    converged = results["converged"]
    assert converged.status == FAIL
    assert converged.detail["unreconciled"] == ["0xb:0", "0xc:0"]
    assert converged.detail["not_yet_final"] == 1
