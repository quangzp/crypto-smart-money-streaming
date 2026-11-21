"""Shared fixtures cho platform tests — Spark session (T2.3) + Postgres cô lập theo schema."""

from __future__ import annotations

import os
import sys
from collections.abc import Iterator
from pathlib import Path

import pytest
from pyspark.sql import SparkSession


def _setup_windows_spark_env() -> None:
    """Windows: trỏ HADOOP_HOME (winutils) + SPARK_DELTA_JARS vào cache máy dev.

    Cache do ``scripts/setup-spark-windows.ps1`` tạo tại ``~/.smbatch``.
    CI (linux) không cần — delta jars đi qua configure_spark_with_delta_pip.
    """
    if sys.platform != "win32":
        return
    home = Path.home() / ".smbatch"
    hadoop = home / "hadoop-3.3.6"
    if hadoop.is_dir():
        os.environ.setdefault("HADOOP_HOME", str(hadoop))
        bin_dir = str(hadoop / "bin")
        if bin_dir not in os.environ.get("PATH", ""):
            os.environ["PATH"] = bin_dir + os.pathsep + os.environ.get("PATH", "")
    jars = home / "delta-jars"
    if jars.is_dir():
        os.environ.setdefault("SPARK_DELTA_JARS", str(jars))


_setup_windows_spark_env()

# Test gọi main() của CLI: không nạp .env của máy (có thể chứa key R2 thật) — smbatch.envfile.
os.environ["SMBATCH_ENV_FILE"] = ""
# Khoá ghi lake (D7) cần Postgres; test bật lại riêng trong test_lakelock.py.
os.environ["LAKE_WRITER_LOCK"] = "0"


@pytest.fixture(scope="session")
def spark() -> Iterator[SparkSession]:
    from smbatch.spark import build_spark_session

    session = build_spark_session("sm-platform-tests")
    yield session
    session.stop()


@pytest.fixture()
def pg() -> Iterator[object]:
    """Kết nối Postgres với schema riêng cho từng test (xóa khi xong).

    Skip khi không kết nối được (chạy local không bật compose) — CI có service
    ``postgres`` nên các test dùng fixture này chạy thật ở đó.
    """
    import uuid

    from smbatch.postgres import connect

    schema = f"t_{uuid.uuid4().hex[:12]}"
    try:
        admin = connect()
    except Exception as exc:  # noqa: BLE001 — mọi lỗi kết nối đều nghĩa là "không có Postgres"
        pytest.skip(f"Postgres không khả dụng: {exc}")
    admin.autocommit = True
    admin.execute(f"CREATE SCHEMA {schema}")
    conn = connect(schema=schema)
    try:
        yield conn
    finally:
        conn.close()
        admin.execute(f"DROP SCHEMA {schema} CASCADE")
        admin.close()
