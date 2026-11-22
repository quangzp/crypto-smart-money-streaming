"""Phần không cần Docker của ``smbatch.drills_docker``."""

from __future__ import annotations

import sqlite3

import pytest

from smbatch import drills_docker


def test_drill_db_is_separate_from_main_db() -> None:
    assert drills_docker.dsn().endswith(f"/{drills_docker.DB_NAME}")
    assert drills_docker.DB_NAME != "smart_money"


def test_job_env_turns_writer_lock_on_and_points_to_drill_db() -> None:
    env = drills_docker.job_env()
    assert env["LAKE_WRITER_LOCK"] == "1"
    assert env["POSTGRES_DSN"] == drills_docker.dsn()


def test_block_of_finds_tx_case_insensitively(tmp_path) -> None:
    db = tmp_path / "sim.db"
    conn = sqlite3.connect(db)
    conn.execute("CREATE TABLE transfers (tx_hash TEXT, block_number INTEGER)")
    conn.execute("INSERT INTO transfers VALUES ('0xABC', 42)")
    conn.commit()
    conn.close()
    assert drills_docker.block_of(str(db), "0xabc") == 42
    with pytest.raises(RuntimeError):
        drills_docker.block_of(str(db), "0xdef")
