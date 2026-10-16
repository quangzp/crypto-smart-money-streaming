"""AC T2.3: kill -9 giữa chừng → restart từ checkpoint → không mất, không trùng.

Chạy job stream thật trong subprocess trên SyntheticSource (file-stream, 1 JSON
/file, ``maxFilesPerTrigger=1``), poll bảng silver qua delta-rs cho tới khi có
dữ liệu rồi **kill cứng cả process tree** (SIGKILL ở Linux, ``taskkill /F /T``
ở Windows). Restart cùng checkpoint bằng ``--available-now`` rồi assert:

- silver chứa đúng bộ dedup_key kỳ vọng, mỗi event đúng 1 row — 7 message
  (4 event unique + 2 nhân bản + 1 hỏng) → 4 row silver (không mất, không trùng);
- record hỏng nằm trong quarantine kèm reason;
- silver/quarantine đọc được bằng delta-rs (cùng bảng hai phía, AD3).
"""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

import pytest
from deltalake import DeltaTable
from deltalake.exceptions import TableNotFoundError

from smplatform.batch.prices.job import build_price_rows, write_prices
from smplatform.ingest.prices import PriceTable

pytestmark = [pytest.mark.spark_slow]

FIXTURES = Path(__file__).parent / "fixtures" / "transfer_raw"
KILL_TIMEOUT_S = 20
JOB_TIMEOUT_S = 300
POLL_INTERVAL_S = 0.5


def _compact(raw: str) -> str:
    """1 file = 1 record: file-stream tách theo dòng nên payload phải 1 dòng
    (đúng dạng compact JSON của một bản ghi gốc Data API)."""
    return json.dumps(json.loads(raw), separators=(",", ":"))


def _seed_synthetic_source(source_dir: Path) -> tuple[set[str], str]:
    """Seed 7 file JSON (6 valid + 1 invalid), 1 record/file để tách micro-batch.

    6 valid = 4 event unique + 2 nhân bản payload y hệt (dedup_key trùng) —
    silver phải ra đúng 4 row sau recovery. Trả về (dedup_key set, invalid
    payload compact) để assert quarantine.
    """
    source_dir.mkdir(parents=True, exist_ok=True)
    valid_names = (
        "eth_native_transfer.json",
        "usdt_cex_dump.json",
        "wbtc_transfer.json",
        "contract_creation_to_null.json",
    )
    expected_keys: set[str] = set()
    for i, name in enumerate(valid_names):
        payload = _compact((FIXTURES / "valid" / name).read_text(encoding="utf-8"))
        (source_dir / f"{i:02d}_valid.json").write_text(payload, encoding="utf-8")
        record = json.loads(payload)
        expected_keys.add(f"{record['tx_hash']}:{record['log_index']}")
    for j, name in enumerate(("usdt_cex_dump.json", "eth_native_transfer.json"), start=4):
        payload = _compact((FIXTURES / "valid" / name).read_text(encoding="utf-8"))
        (source_dir / f"{j:02d}_valid_dup.json").write_text(payload, encoding="utf-8")
    invalid_payload = _compact(
        (FIXTURES / "invalid" / "uppercase_tx_hash.json").read_text(encoding="utf-8")
    )
    (source_dir / "06_invalid.json").write_text(invalid_payload, encoding="utf-8")
    return expected_keys, invalid_payload


def _job_env(src_dir: Path) -> dict[str, str]:
    env = os.environ.copy()
    env["PYTHONPATH"] = str(src_dir) + os.pathsep + env.get("PYTHONPATH", "")
    env["PYSPARK_PYTHON"] = sys.executable
    env.setdefault("SPARK_LOG_LEVEL", "ERROR")
    return env


def _spawn_job(args: list[str], env: dict[str, str], log_path: Path) -> subprocess.Popen:
    log = log_path.open("wb")
    kwargs: dict = {"stdout": log, "stderr": subprocess.STDOUT}
    if sys.platform == "win32":
        kwargs["creationflags"] = subprocess.CREATE_NEW_PROCESS_GROUP
    else:
        kwargs["start_new_session"] = True
    return subprocess.Popen(
        [sys.executable, "-m", "smplatform.batch.silver.job", *args], env=env, **kwargs
    )


def _kill_tree(process: subprocess.Popen) -> None:
    """Kill cứng cả tree (python + JVM) — tương đương kill -9 ở Linux."""
    if sys.platform == "win32":
        subprocess.run(
            ["taskkill", "/F", "/T", "/PID", str(process.pid)],
            check=False,
            capture_output=True,
        )
    else:
        os.killpg(os.getpgid(process.pid), signal.SIGKILL)
    process.wait(timeout=KILL_TIMEOUT_S)


def _silver_rows(silver_uri: str) -> list[dict]:
    """Đọc silver qua delta-rs (đồng thời là bằng chứng hai phía đọc cùng bảng)."""
    return DeltaTable(silver_uri).to_pyarrow_dataset().to_table().to_pylist()


def _wait_for(predicate, timeout_s: float, message: str):
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            result = predicate()
        except (FileNotFoundError, TableNotFoundError):
            # bảng chưa commit xong (dir có sẵn, log rỗng) — poll tiếp
            result = None
        if result:
            return result
        time.sleep(POLL_INTERVAL_S)
    raise AssertionError(f"timeout sau {timeout_s}s: {message}")


def test_kill9_restart_recovers_exactly_once(tmp_path) -> None:
    source_dir = tmp_path / "source"
    silver_uri = (tmp_path / "silver").as_posix()
    checkpoint = (tmp_path / "checkpoint").as_posix()
    quarantine = (tmp_path / "quarantine").as_posix()
    expected_keys, invalid_payload = _seed_synthetic_source(source_dir)
    assert len(expected_keys) == 4
    prices_uri = (tmp_path / "prices_daily").as_posix()
    write_prices(
        build_price_rows(PriceTable({"ETH": {"2024-09-25": 2600.0}, "WBTC": {"2024-09-25": 6e4}})),
        prices_uri,
    )

    env = _job_env(Path(__file__).parents[1] / "src")
    base_args = [
        "--source-format",
        "synthetic",
        "--source-uri",
        source_dir.as_posix(),
        "--silver-uri",
        silver_uri,
        "--prices-uri",
        prices_uri,
        "--checkpoint-uri",
        checkpoint,
        "--quarantine-uri",
        quarantine,
        "--max-files-per-trigger",
        "1",
        "--trigger-interval",
        "4 seconds",
    ]

    # Lần 1: chạy liên tục, kill cứng ngay khi batch đầu ghi vào silver
    job1 = _spawn_job(base_args, env, tmp_path / "job1.log")
    try:
        _wait_for(
            lambda: _silver_rows(silver_uri) if Path(silver_uri).is_dir() else None,
            JOB_TIMEOUT_S,
            "silver chưa có batch nào sau lần chạy đầu",
        )
        first_phase_keys = {f"{r['tx_hash']}:{r['log_index']}" for r in _silver_rows(silver_uri)}
        assert 0 < len(first_phase_keys) < len(expected_keys), (
            f"lần chạy 1 không kết thúc giữa chừng: {sorted(first_phase_keys)}"
        )
    finally:
        _kill_tree(job1)
    assert len({f"{r['tx_hash']}:{r['log_index']}" for r in _silver_rows(silver_uri)}) < len(
        expected_keys
    ), "lần chạy 1 phải kết thúc giữa chừng để test chứng minh recovery"

    # Lần 2: restart cùng checkpoint, chạy tới cạn nguồn rồi thoát rc=0
    job2 = _spawn_job([*base_args, "--available-now"], env, tmp_path / "job2.log")
    rc = job2.wait(timeout=JOB_TIMEOUT_S)
    log2 = (tmp_path / "job2.log").read_text(encoding="utf-8", errors="replace")
    assert rc == 0, f"restart fail rc={rc}: {log2[-2000:]}"

    rows = _silver_rows(silver_uri)
    final_keys = {f"{r['tx_hash']}:{r['log_index']}" for r in rows}
    assert len(rows) == len(expected_keys), f"thiếu/dư row: {sorted(final_keys)}"
    assert final_keys == expected_keys, "mất event sau recovery"

    quarantined = DeltaTable(quarantine).to_pyarrow_table().to_pylist()
    assert [(r["reason"], r["payload"]) for r in quarantined] == [("bad_tx_hash", invalid_payload)]
