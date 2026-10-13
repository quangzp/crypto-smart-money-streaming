"""Shared fixtures cho platform tests — Spark session (T2.3)."""

from __future__ import annotations

import os
import sys
from collections.abc import Iterator
from pathlib import Path

import pytest
from pyspark.sql import SparkSession


def _setup_windows_spark_env() -> None:
    """Windows: trỏ HADOOP_HOME (winutils) + SPARK_DELTA_JARS vào cache máy dev.

    Cache do ``scripts/setup-spark-windows.ps1`` tạo tại ``~/.smplatform``.
    CI (linux) không cần — delta jars đi qua configure_spark_with_delta_pip.
    """
    if sys.platform != "win32":
        return
    home = Path.home() / ".smplatform"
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


@pytest.fixture(scope="session")
def spark() -> Iterator[SparkSession]:
    from smplatform.stream.job import build_spark_session

    session = build_spark_session("sm-platform-tests")
    yield session
    session.stop()
