from __future__ import annotations

import glob
import hashlib
import os
import sys
from pathlib import Path

import pytest

from smplatform.core.labels import Label, LabelRegistry

BINANCE_HOT = "0x" + "b1" * 20
BINANCE_COLD = "0x" + "b2" * 20
COINBASE = "0x" + "c1" * 20
WINTERMUTE = "0x" + "a1" * 20
WINTERMUTE_2 = "0x" + "a2" * 20
RETAIL = "0x" + "e1" * 20
T0 = 1_790_000_000 - 1_790_000_000 % 86400


@pytest.fixture
def labels() -> LabelRegistry:
    return LabelRegistry(
        [
            Label(BINANCE_HOT, "Binance", "CEX", "Binance 14"),
            Label(BINANCE_COLD, "Binance", "CEX", "Binance 8"),
            Label(COINBASE, "Coinbase", "CEX", "Coinbase 10"),
            Label(WINTERMUTE, "Wintermute", "FUND_MM", "Wintermute 1"),
            Label(WINTERMUTE_2, "Wintermute", "FUND_MM", "Wintermute 2"),
        ]
    )


_seq = {"n": 0}


def transfer(
    src: str, dst: str, amount: float, ts: int, token: str = "ETH", price: float = 2000.0
) -> dict:
    _seq["n"] += 1
    return {
        "tx_hash": "0x" + hashlib.sha256(str(_seq["n"]).encode()).hexdigest(),
        "log_index": 0,
        "block_number": ts // 12,
        "block_time": ts,
        "from_address": src,
        "to_address": dst,
        "token_symbol": token,
        "amount": str(amount),
        "value_usd": amount * price,
    }


def build_test_spark():
    """SparkSession + Delta cho test; Windows dùng cache ``~/.smbatch`` (winutils + jar Delta,
    ``scripts/setup-spark-windows.ps1``) như test batch — không cần mạng/Ivy. Không khởi động được
    ⇒ ``pytest.skip``."""
    pytest.importorskip("pyspark")
    pytest.importorskip("delta")
    from pyspark.sql import SparkSession

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    home = Path.home() / ".smbatch"
    jars = sorted(glob.glob(str(home / "delta-jars" / "*.jar")))
    if sys.platform == "win32" and (home / "hadoop-3.3.6").is_dir():
        os.environ.setdefault("HADOOP_HOME", str(home / "hadoop-3.3.6"))
        os.environ["PATH"] = str(home / "hadoop-3.3.6" / "bin") + os.pathsep + os.environ["PATH"]
    builder = (
        SparkSession.builder.master("local[2]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
    )
    try:
        if jars:
            classpath = os.pathsep.join(jars)
            builder = builder.config("spark.driver.extraClassPath", classpath).config(
                "spark.executor.extraClassPath", classpath
            )
            return builder.getOrCreate()
        from delta import configure_spark_with_delta_pip

        return configure_spark_with_delta_pip(builder).getOrCreate()
    except Exception as exc:  # noqa: BLE001 — thiếu Java / jar Delta
        pytest.skip(f"không khởi động được Spark: {exc}")
