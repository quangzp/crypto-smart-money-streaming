"""Cấu hình jar của Spark session (``configure_jars``) — không khởi động JVM.

Regression: khi đặt ``SPARK_DELTA_JARS`` (Windows dev), ``SPARK_EXTRA_PACKAGES``
từng bị bỏ qua → job đọc Kafka/MinIO thiếu connector (docs/design/local-run.md).

Dùng ``SparkSession.Builder()`` thật (``configure_spark_with_delta_pip`` kiểm tra
đúng kiểu); builder chỉ ghi option, JVM chỉ khởi động ở ``getOrCreate()``.
"""

from __future__ import annotations

import pytest
from pyspark.sql import SparkSession

from smplatform.stream.job import configure_jars, extra_packages

KAFKA_PKG = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1"
AWS_PKG = "org.apache.hadoop:hadoop-aws:3.3.4"


def _conf(builder: SparkSession.Builder) -> dict[str, str]:
    return dict(builder._options)


@pytest.fixture
def delta_jar_dir(tmp_path):
    (tmp_path / "delta-spark_2.12-3.2.1.jar").write_bytes(b"")
    return tmp_path


def test_extra_packages_parses_and_strips(monkeypatch):
    monkeypatch.setenv("SPARK_EXTRA_PACKAGES", f" {KAFKA_PKG} ,, {AWS_PKG},")
    assert extra_packages() == [KAFKA_PKG, AWS_PKG]


def test_extra_packages_empty_when_unset(monkeypatch):
    monkeypatch.delenv("SPARK_EXTRA_PACKAGES", raising=False)
    assert extra_packages() == []


def test_local_jars_still_apply_extra_packages(monkeypatch, delta_jar_dir):
    monkeypatch.setenv("SPARK_DELTA_JARS", str(delta_jar_dir))
    monkeypatch.setenv("SPARK_EXTRA_PACKAGES", f"{KAFKA_PKG},{AWS_PKG}")

    conf = _conf(configure_jars(SparkSession.Builder()))

    assert "delta-spark_2.12-3.2.1.jar" in conf["spark.driver.extraClassPath"]
    assert conf["spark.executor.extraClassPath"] == conf["spark.driver.extraClassPath"]
    assert conf["spark.jars.packages"] == f"{KAFKA_PKG},{AWS_PKG}"


def test_local_jars_without_extra_packages_stays_offline(monkeypatch, delta_jar_dir):
    monkeypatch.setenv("SPARK_DELTA_JARS", str(delta_jar_dir))
    monkeypatch.delenv("SPARK_EXTRA_PACKAGES", raising=False)

    conf = _conf(configure_jars(SparkSession.Builder()))

    assert "spark.driver.extraClassPath" in conf
    assert "spark.jars.packages" not in conf  # không kéo Maven khi không cần


def test_pip_path_merges_delta_and_extra_packages(monkeypatch):
    monkeypatch.delenv("SPARK_DELTA_JARS", raising=False)
    monkeypatch.setenv("SPARK_EXTRA_PACKAGES", KAFKA_PKG)

    conf = _conf(configure_jars(SparkSession.Builder()))

    packages = conf["spark.jars.packages"].split(",")
    assert any(p.startswith("io.delta:delta-spark_2.12:") for p in packages)
    assert KAFKA_PKG in packages
    assert "spark.driver.extraClassPath" not in conf
