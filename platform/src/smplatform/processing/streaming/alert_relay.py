from __future__ import annotations

import datetime as dt
import logging
import os
import time
from typing import TYPE_CHECKING, Any

from smplatform.core.alert_event import AlertEventV1, compute_alert_id
from smplatform.processing.common.settings import CHECKPOINTS, GOLD_ALERTS, KAFKA

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

log = logging.getLogger("alert_relay")

TOPIC = os.environ.get("KAFKA_ALERT_TOPIC", "alerts.v1")
SOURCE_MODE = os.environ.get("SOURCE_MODE", "live")
DATASET_ID = os.environ.get("DATASET_ID", "ethereum-mainnet")
CHAIN_ID = int(os.environ.get("CHAIN_ID", "1"))
CHECKPOINT_PATH = os.path.join(CHECKPOINTS, "stream", "alert_relay")
TRIGGER = os.environ.get("TRIGGER", "15 seconds")
BOOTSTRAP_FROM_START = os.environ.get("BOOTSTRAP_FROM_START", "0") == "1"


def row_to_event_dict(row: dict) -> dict:
    """Map a Delta CDF row dictionary into AlertEventV1 compatible dictionary."""
    tx_hash = str(row.get("tx_hash", "")).lower()
    log_index = int(row.get("log_index", 0))
    chain_id = int(row.get("chain_id", CHAIN_ID))
    alert_type = "whale_to_exchange"

    event_ts = row.get("ts")
    if isinstance(event_ts, dt.datetime):
        event_time = event_ts.replace(tzinfo=dt.UTC).isoformat()
    elif isinstance(event_ts, str):
        event_time = event_ts
    else:
        event_time = dt.datetime.now(dt.UTC).isoformat()

    commit_ts = row.get("_commit_timestamp")
    if isinstance(commit_ts, dt.datetime):
        detected_at = commit_ts.replace(tzinfo=dt.UTC).isoformat()
    elif isinstance(commit_ts, str):
        detected_at = commit_ts
    else:
        detected_at = dt.datetime.now(dt.UTC).isoformat()

    amount_val = row.get("amount")
    amount_str = f"{amount_val:.6f}" if isinstance(amount_val, float) else str(amount_val or "0")

    val_usd = row.get("value_usd")
    val_usd_str = f"{val_usd:.2f}" if isinstance(val_usd, float) else str(val_usd or "0")

    alert_id = compute_alert_id(chain_id, tx_hash, log_index, alert_type)
    commit_ver = row.get("_commit_version")

    return {
        "schema_version": 1,
        "alert_id": alert_id,
        "alert_type": alert_type,
        "rule_version": "v1",
        "chain_id": chain_id,
        "tx_hash": tx_hash,
        "log_index": log_index,
        "event_time": event_time,
        "detected_at": detected_at,
        "from_address": str(row.get("from_address", "")).lower(),
        "from_entity": row.get("from_entity"),
        "to_address": str(row.get("to_address", "")).lower(),
        "to_entity": row.get("to_entity"),
        "token": str(row.get("token", "ETH")),
        "amount": amount_str,
        "value_usd": val_usd_str,
        "severity": str(row.get("severity", "HIGH")),
        "source_mode": row.get("source_mode", SOURCE_MODE),
        "dataset_id": row.get("dataset_id", DATASET_ID),
        "source_commit_version": int(commit_ver) if commit_ver is not None else None,
    }


def row_to_kafka_record(row: dict) -> tuple[str, str]:
    """Convert row to Kafka (key, value) JSON pair with validation."""
    data = row_to_event_dict(row)
    # Validate via Pydantic model
    event = AlertEventV1(**data)
    return event.alert_id, event.model_dump_json()


def get_latest_commit_version(spark: SparkSession, delta_path: str) -> int | None:
    """Return the latest commit version of a Delta table, or None when it does not exist."""
    from smplatform.processing.common.io import table_exists

    try:
        from delta.tables import DeltaTable

        if not table_exists(spark, delta_path):
            return None
        dt_table = DeltaTable.forPath(spark, delta_path)
        history = dt_table.history(1).select("version").collect()
        if history:
            return int(history[0].version)
    except Exception as exc:
        log.warning("Không đọc được Delta history cho %s: %s", delta_path, exc)
    return None


def bootstrap_boundary(spark: SparkSession, checkpoint_path: str, delta_path: str) -> int:
    """Persist the first-run boundary using Hadoop FS (local or S3), before streaming."""
    path = spark._jvm.org.apache.hadoop.fs.Path(checkpoint_path + "/bootstrap-version")
    fs = path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    if fs.exists(path):
        stream = fs.open(path)
        try:
            return int(stream.readUTF())
        finally:
            stream.close()
    # Existing Spark checkpoint is authoritative; do not re-bootstrap on restart.
    metadata = spark._jvm.org.apache.hadoop.fs.Path(checkpoint_path + "/metadata")
    if fs.exists(metadata):
        return -1
    version = -1 if BOOTSTRAP_FROM_START else get_latest_commit_version(spark, delta_path)
    if version is None:
        raise RuntimeError("Không đọc được Gold version; không thể bootstrap relay an toàn")
    fs.mkdirs(path.getParent())
    stream = fs.create(path, False)
    try:
        stream.writeUTF(str(version))
    finally:
        stream.close()
    return version


def start_relay(
    spark: SparkSession,
    gold_alerts_path: str = GOLD_ALERTS,
    kafka_bootstrap: str = KAFKA,
    topic: str = TOPIC,
    checkpoint_path: str = CHECKPOINT_PATH,
) -> Any:
    """Start Spark streaming query reading CDF from gold/alerts and publishing to Kafka."""
    from pyspark.sql import functions as F

    from smplatform.processing.common.gold import enable_cdf
    from smplatform.processing.common.io import table_exists

    # Wait until table exists
    while not table_exists(spark, gold_alerts_path):
        log.info("Chờ bảng %s được tạo...", gold_alerts_path)
        time.sleep(5)

    enable_cdf(spark, gold_alerts_path)
    reader = spark.readStream.format("delta").option("readChangeFeed", "true")

    boundary = bootstrap_boundary(spark, checkpoint_path, gold_alerts_path)
    if boundary >= 0:
        # V exists now; requesting V+1 can fail before the next commit is created.
        # Persist V and exclude it below, including on restart.
        reader = reader.option("startingVersion", boundary)

    cdf_stream = reader.load(gold_alerts_path)
    if boundary >= 0:
        cdf_stream = cdf_stream.filter(F.col("_commit_version") > boundary)

    # Process CDF rows
    def publish_batch(batch_df: DataFrame, batch_id: int) -> None:
        if batch_df.isEmpty():
            return

        # Separate inserts from restatements (update/delete)
        inserts = batch_df.filter(F.col("_change_type") == "insert")
        restatements = batch_df.filter(F.col("_change_type") != "insert")

        if not restatements.isEmpty():
            types = [
                r._change_type for r in restatements.select("_change_type").distinct().collect()
            ]
            log.warning(
                "Lô %d: phát hiện %d restatements CDF (loại: %s) - không gửi lại Discord",
                batch_id,
                restatements.count(),
                types,
            )

        if inserts.isEmpty():
            return

        rows = inserts.collect()
        kafka_records = []
        for r in rows:
            try:
                k, v = row_to_kafka_record(r.asDict())
                kafka_records.append((k, v))
            except Exception as exc:
                log.error("Lỗi parse AlertEventV1 từ Delta row %s: %s", r, exc)
                raise  # Keep the checkpoint before this batch; never silently lose alerts.

        if not kafka_records:
            return

        # Write to Kafka using Spark DataFrame
        spark_records = spark.createDataFrame(kafka_records, "key string, value string")
        (
            spark_records.write.format("kafka")
            .option("kafka.bootstrap.servers", kafka_bootstrap)
            .option("topic", topic)
            .save()
        )
        log.info(
            "Lô %d: đã publish %d alerts lên Kafka topic %s", batch_id, len(kafka_records), topic
        )

    return (
        cdf_stream.writeStream.queryName("alert_relay")
        .option("checkpointLocation", checkpoint_path)
        .trigger(processingTime=TRIGGER)
        .foreachBatch(publish_batch)
        .start()
    )


def main() -> None:
    from smplatform.processing.common.io import spark_session

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    spark = spark_session("smart-money-alert-relay")
    query = start_relay(spark)
    log.info("Alert relay đã khởi động: %s -> Kafka %s", GOLD_ALERTS, TOPIC)
    query.awaitTermination()


if __name__ == "__main__":
    main()
