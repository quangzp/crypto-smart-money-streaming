"""GĐ6 — bộ drill offline (``smbatch.drills``): phần không cần Spark.

Simulator thật (DB nhỏ) → proxy lỗi → ``BatchIngestWorker`` → raw → bronze: lỗi nguồn (trùng bản
ghi, gửi lại trang, 500) làm bronze có bản trùng nhưng I1 vẫn PASS (dải liền, ingest = bronze);
kết quả chấm điểm ghi đúng một dòng vào ``results.md``.
"""

from __future__ import annotations

import pytest

pytest.importorskip("simulator")

from simulator.storage.sqlite import connect, upsert_transfers  # noqa: E402
from smbatch import drills  # noqa: E402
from smbatch.verify import sources  # noqa: E402
from smbatch.verify.invariants import FAIL, PASS, CheckResult  # noqa: E402

A, B = "0x" + "aa" * 20, "0x" + "bb" * 20


@pytest.fixture()
def sim_db(tmp_path):
    path = tmp_path / "sim.db"
    conn = connect(path)
    upsert_transfers(
        conn,
        [
            {
                "tx_hash": f"0x{i:064x}",
                "log_index": i % 3,
                "block_number": 1000 + i // 3,
                "block_time": 1786143131 + i * 4,
                "from_address": A,
                "to_address": B,
                "token_symbol": "USDT",
                "token_address": "0xdac17f958d2ee523a2206206994597c13d831ec7",
                "amount_raw": str(10**6 * (i + 1)),
                "decimals": 6,
            }
            for i in range(300)
        ],
    )
    conn.close()
    return str(path)


def _bronze_keys(lane: drills.Lane) -> set[str]:
    table = sources.read_delta(lane.lake.bronze, ["tx_hash", "log_index"])
    return {f"{t}:{i}" for t, i in zip(*table.to_pydict().values(), strict=True)}


def test_faulty_source_duplicates_but_keeps_i1(sim_db, tmp_path):
    clean = drills.Lane(tmp_path / "clean")
    ingested = drills.ingest(clean, sim_db, (1000, 1099), 25, 40)
    drills.load_bronze(clean, ingested.ranges)
    assert len(ingested.ranges) == 4 and all(r.status == "done" for r in ingested.ranges)

    faulty = drills.Lane(tmp_path / "faulty")
    faults = {"duplicate_rate": 0.3, "replay_rate": 1.0, "seed": 1}
    got = drills.ingest(faulty, sim_db, (1000, 1099), 25, 40, faults)
    loaded = drills.load_bronze(faulty, got.ranges, order_seed=3, repeat=2)
    assert got.proxy["duplicated"] > 0 and got.proxy["replayed_pages"] > 0
    assert drills.count_rows(faulty.lake.bronze) > drills.count_rows(clean.lake.bronze)
    assert _bronze_keys(faulty) == _bronze_keys(clean), "trùng, lệch thứ tự nhưng không mất"
    checks = {c.name: c.status for c in drills.lane_checks(faulty, got, loaded)}
    assert checks["range_coverage"] == PASS
    assert checks["ingest_vs_bronze"] == PASS, "nạp lại dải không bị tính trùng"


def test_dropped_blocks_show_up_as_missing(sim_db, tmp_path):
    lane = drills.Lane(tmp_path / "reorg")
    got = drills.ingest(lane, sim_db, (1000, 1099), 50, 500, {"drop_blocks": [[1010, 1019]]})
    drills.load_bronze(lane, got.ranges)
    assert got.proxy["dropped"] == 30
    assert drills.count_rows(lane.lake.bronze) == 300 - 30


def test_append_results_writes_one_row(tmp_path):
    path = tmp_path / "results.md"
    result = drills.DrillResult("DD9", "thử | ký tự", notes=["a"], rto_s=1.5)
    result.checks.append(CheckResult("I3", "gold_alerts_identical", PASS, {}))
    drills.append_results(path, result)
    result.require("cổng BLOCKED", False)
    result.checks.append(CheckResult("I2", "silver_unique", FAIL, {}))
    drills.append_results(path, result)
    rows = [line for line in path.read_text("utf-8").splitlines() if "DD9" in line]
    assert len(rows) == 2 and rows[0].count("|") == 7, "ký tự | trong ghi chú bị thay"
    assert "| PASS | 1.5 |" in rows[0]
    assert "| FAIL |" in rows[1] and "I2 silver_unique" in rows[1] and "cổng BLOCKED" in rows[1]
