"""Spark session dùng chung cho cả luồng Batching (silver/gold) và luồng Real-time.

Delta 3.x (extension + DeltaCatalog), timezone UTC (bắt buộc cho ``date``/
event-time determinism). Jars Delta: ``SPARK_DELTA_JARS`` (đường dẫn local —
không cần mạng) hoặc ``configure_spark_with_delta_pip`` (CI);
``SPARK_EXTRA_PACKAGES`` (Kafka, hadoop-aws) áp dụng ở cả hai trường hợp.
Checkpoint/bảng có thể là ``s3a://`` (MinIO): đặt ``MINIO_ENDPOINT`` để tự gắn
fs.s3a.* ; URI ``s3://`` được chuẩn hóa thành ``s3a://``.
"""

from __future__ import annotations

import glob
import os
import sys

from pyspark.sql import SparkSession

from smbatch.envfile import minio_endpoint

DELTA_EXTENSION = "io.delta.sql.DeltaSparkSessionExtension"
DELTA_CATALOG = "org.apache.spark.sql.delta.catalog.DeltaCatalog"


def local_delta_jars() -> str | None:
    """Jars Delta local từ ``SPARK_DELTA_JARS`` (file/dir, phân tách pathsep) — None nếu trống."""
    raw = os.environ.get("SPARK_DELTA_JARS", "")
    if not raw:
        return None
    paths: list[str] = []
    for chunk in raw.split(os.pathsep):
        if not chunk:
            continue
        if os.path.isdir(chunk):
            paths.extend(sorted(glob.glob(os.path.join(chunk, "*.jar"))))
        elif os.path.exists(chunk):
            paths.append(chunk)
    return os.pathsep.join(paths) if paths else None


def extra_packages() -> list[str]:
    """Maven coordinates từ ``SPARK_EXTRA_PACKAGES`` (phân tách dấu phẩy) — Kafka, hadoop-aws."""
    raw = os.environ.get("SPARK_EXTRA_PACKAGES", "")
    return [pkg.strip() for pkg in raw.split(",") if pkg.strip()]


def configure_jars(builder: SparkSession.Builder) -> SparkSession.Builder:
    """Gắn jar Delta + extra packages vào builder.

    - ``SPARK_DELTA_JARS`` đặt (Windows dev, không mạng): Delta qua classpath local;
      extra packages (nếu có) vẫn resolve qua ``spark.jars.packages`` — trước đây bị
      bỏ qua, job đọc Kafka/MinIO thiếu connector.
    - Không đặt (CI/cluster): ``configure_spark_with_delta_pip`` gộp Delta + extra packages.
    """
    extra = extra_packages()
    jars = local_delta_jars()
    if jars:
        builder = builder.config("spark.driver.extraClassPath", jars)
        builder = builder.config("spark.executor.extraClassPath", jars)
        if extra:
            builder = builder.config("spark.jars.packages", ",".join(extra))
        return builder
    from delta import configure_spark_with_delta_pip

    return configure_spark_with_delta_pip(builder, extra_packages=extra or None)


def to_spark_uri(uri: str) -> str:
    """Spark dùng scheme ``s3a://`` cho S3/MinIO (delta-rs dùng ``s3://``)."""
    if uri.startswith("s3://"):
        return "s3a://" + uri[len("s3://") :]
    return uri


def s3a_retry_conf(env=None) -> tuple[tuple[str, str], ...]:
    """Retry/timeout của S3A (GĐ3) — R2 qua Internet: 5xx, throttle, timeout lẻ tẻ.

    Hadoop 3.3: ``retry.limit``/``retry.interval`` cho lỗi có thể thử lại (5xx, IO), ``attempts``
    cho lỗi kết nối của AWS SDK, ``throttle`` cho 503 SlowDown. Đơn vị thời gian: ms.
    """
    environ = os.environ if env is None else env
    get = environ.get
    pairs = {
        "fs.s3a.attempts.maximum": get("S3A_ATTEMPTS", "10"),
        "fs.s3a.retry.limit": get("S3A_RETRY_LIMIT", "10"),
        "fs.s3a.retry.interval": get("S3A_RETRY_INTERVAL", "1000ms"),
        "fs.s3a.retry.throttle.limit": get("S3A_THROTTLE_LIMIT", "20"),
        "fs.s3a.retry.throttle.interval": get("S3A_THROTTLE_INTERVAL", "1000ms"),
        "fs.s3a.connection.establish.timeout": get("S3A_CONNECT_TIMEOUT_MS", "10000"),
        "fs.s3a.connection.timeout": get("S3A_SOCKET_TIMEOUT_MS", "120000"),
    }
    return tuple((f"spark.hadoop.{key}", value) for key, value in pairs.items())


def apply_minio_conf(builder: SparkSession.Builder) -> SparkSession.Builder:
    """Gắn fs.s3a.* từ env MinIO (đặt ``MINIO_ENDPOINT``); không có → builder nguyên trạng."""
    endpoint = minio_endpoint()
    if not endpoint:
        return builder
    allow_http = os.environ.get("MINIO_ALLOW_HTTP", "true").lower() == "true"
    creds = (
        (
            "spark.hadoop.fs.s3a.access.key",
            os.environ.get("MINIO_ROOT_USER", "minioadmin"),
        ),
        (
            "spark.hadoop.fs.s3a.secret.key",
            os.environ.get("MINIO_ROOT_PASSWORD", "minioadmin"),
        ),
        ("spark.hadoop.fs.s3a.endpoint", endpoint),
        ("spark.hadoop.fs.s3a.path.style.access", "true"),
        ("spark.hadoop.fs.s3a.connection.ssl.enabled", "false" if allow_http else "true"),
        *s3a_retry_conf(),
    )
    for key, value in creds:
        builder = builder.config(key, value)
    return builder


def build_spark_session(app_name: str = "smbatch") -> SparkSession:
    # python worker của JVM phải đúng interpreter đang chạy (Windows hay dính
    # stub "python" của Microsoft Store trên PATH)
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.environ.get("SPARK_MASTER", "local[*]"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.extensions", DELTA_EXTENSION)
        .config("spark.sql.catalog.spark_catalog", DELTA_CATALOG)
        .config(
            "spark.sql.shuffle.partitions",
            os.environ.get("SPARK_SHUFFLE_PARTITIONS", "8"),
        )
        .config("spark.ui.enabled", os.environ.get("SPARK_UI_ENABLED", "false"))
        .config("spark.log.level", os.environ.get("SPARK_LOG_LEVEL", "WARN"))
    )
    builder = apply_minio_conf(builder)
    return configure_jars(builder).getOrCreate()
