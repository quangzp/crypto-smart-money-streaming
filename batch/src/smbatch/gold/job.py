"""Batch job silver → gold (T2.4): chạy tay hoặc theo lịch, MERGE idempotent.

Chạy:
    python -m smbatch.gold.job --silver-uri data/lake/batch/silver/transfers \
        --gold-uri data/lake/batch/gold

Chạy lại nhiều lần không sinh trùng (Delta MERGE). Bước đầu: làm mới label registry
(seed + nhãn tay + deposit address suy ra — ``batch.registry``), enrich as-of theo event-time.
Đầu ra gold:

- ``<gold-uri>/label_registry``   — g_label_registry (SCD2, ghi nguyên khối khi đổi)
- ``<gold-uri>/baseline``         — g_baseline (median/MAD per entity × giờ)
- ``<gold-uri>/alerts``           — g_alerts (partition date)
- ``<gold-uri>/netflow``          — g_netflow
- ``<gold-uri>/netflow_by_token`` — g_netflow_by_token

Suppressed (AD8-3) chỉ log/metric, không ghi bảng. Đối soát trong gold (T3.3c): dòng ``final``
lần trước vắng trong kết quả mới ⇒ ``retracted`` + lý do (``batch.gold.retract``), không xóa.
"""

from __future__ import annotations

import argparse
import os
import sys
import time

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from smbatch.envfile import load_env_file
from smbatch.rules.schema import (
    G_ALERTS_SCHEMA,
    G_NETFLOW_BY_TOKEN_SCHEMA,
    G_NETFLOW_SCHEMA,
    load_config,
)

DEFAULT_GOLD_URI = "data/lake/batch/gold"


def _merge_upsert(target: DeltaTable, df, keys: str | list[str]) -> None:
    """Upsert theo khóa — gold là aggregate có thể đổi giá trị khi recompute
    (late data/đối soát), khác sink silver chỉ cần insert-only."""
    if isinstance(keys, str):
        keys = [keys]
    condition = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    (
        target.alias("t")
        .merge(df.alias("s"), condition)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


def _add_missing_columns(spark, uri: str, df) -> None:
    """Bảng gold tạo trước khi schema thêm cột (vd. ``retract_reason`` T3.3c) ⇒ thêm cột
    bằng một lần append 0 dòng ``mergeSchema`` — MERGE ``UpdateAll`` không tự tiến hóa schema."""
    existing = set(spark.read.format("delta").load(uri).columns)
    if set(df.columns) - existing:
        df.limit(0).write.format("delta").mode("append").option("mergeSchema", "true").save(uri)


def write_gold(
    spark,
    df,
    uri: str,
    keys: str | list[str],
    partition_by: str | None = None,
) -> int:
    """MERGE upsert idempotent (tạo bảng lần đầu bằng append). Trả về số row batch."""
    if DeltaTable.isDeltaTable(spark, uri):
        _add_missing_columns(spark, uri, df)
        _merge_upsert(DeltaTable.forPath(spark, uri), df, keys)
    else:
        writer = df.write.format("delta").mode("append")
        if partition_by:
            writer = writer.partitionBy(partition_by)
        writer.save(uri)
    return df.count()


def _with_retractions(spark, df, uri: str, retract) -> tuple[object, int]:
    """Kết quả mới ∪ dòng ``retracted`` (so với gold hiện có) → (DataFrame để MERGE, số rút lại).

    Phần rút lại được cache + đếm trước khi MERGE vào chính bảng nó đọc."""
    if not DeltaTable.isDeltaTable(spark, uri):
        return df, 0
    retracted = retract(spark.read.format("delta").load(uri)).cache()
    count = retracted.count()
    return (df.unionByName(retracted) if count else df), count


def run_gold_batch(
    spark,
    silver_uri: str,
    gold_uri: str,
    registry_path: str | None = None,
    config_path: str | None = None,
    manual_labels_path: str | None = None,
    run_id: str | None = None,
) -> dict[str, int]:
    """Làm mới label registry (seed + nhãn tay + deposit, SCD2) rồi tính gold từ silver.

    ``registry_path`` = seed list (``config/seed_addresses.yaml``) — nguồn nhãn gốc của registry.

    D5: đọc silver ở **một version cố định** và ghi ``<gold>/_manifest`` sau cùng
    (``smbatch.gold.manifest``) — người đọc gold luôn thấy một snapshot nhất quán.
    """
    from smbatch.baseline.job import refresh_baseline
    from smbatch.gold.retract import retract_alerts, retract_windows
    from smbatch.registry.job import refresh_registry
    from smbatch.rules.transform import (
        build_alerts,
        build_netflow,
        build_netflow_by_token,
        enrich,
    )

    config = load_config(config_path)
    to_spark_uri = _to_spark_uri
    silver_spark_uri = to_spark_uri(silver_uri)
    silver_version = _latest_version(spark, silver_spark_uri)
    silver_df = (
        spark.read.format("delta").option("versionAsOf", silver_version).load(silver_spark_uri)
    )
    bounds = silver_df.agg(F.min("block_time"), F.max("block_time")).first()
    registry, registry_stats = refresh_registry(
        spark, silver_df, gold_uri, config, registry_path, manual_labels_path
    )
    enriched = enrich(silver_df, registry)
    baseline, baseline_stats = refresh_baseline(spark, enriched, gold_uri, config)

    alerts, suppressed = build_alerts(enriched, config, baseline)
    alerts_uri = to_spark_uri(f"{gold_uri.rstrip('/')}/alerts")
    netflow_uri = to_spark_uri(f"{gold_uri.rstrip('/')}/netflow")
    by_token_uri = to_spark_uri(f"{gold_uri.rstrip('/')}/netflow_by_token")

    # kết quả mới dùng cho rút lại + MERGE + đếm ⇒ cache để không tính lại từ silver mỗi lần
    alerts = alerts.select(*[f.name for f in G_ALERTS_SCHEMA.fields]).cache()
    alerts_out, alerts_retracted = _with_retractions(
        spark, alerts, alerts_uri, lambda prev: retract_alerts(prev, alerts, enriched)
    )
    write_gold(spark, alerts_out, alerts_uri, "alert_id", partition_by="date")
    alerts_count = alerts.count()

    netflow_keys = ["entity_key", "window_start_ts"]
    netflow = (
        build_netflow(enriched, config).select(*[f.name for f in G_NETFLOW_SCHEMA.fields]).cache()
    )
    netflow_out, netflow_retracted = _with_retractions(
        spark, netflow, netflow_uri, lambda prev: retract_windows(prev, netflow, netflow_keys)
    )
    write_gold(spark, netflow_out, netflow_uri, netflow_keys)
    netflow_count = netflow.count()

    by_token_keys = ["entity_key", "token_symbol", "window_start_ts"]
    by_token = (
        build_netflow_by_token(enriched, config)
        .select(*[f.name for f in G_NETFLOW_BY_TOKEN_SCHEMA.fields])
        .cache()
    )
    by_token_out, by_token_retracted = _with_retractions(
        spark, by_token, by_token_uri, lambda prev: retract_windows(prev, by_token, by_token_keys)
    )
    write_gold(spark, by_token_out, by_token_uri, by_token_keys)
    by_token_count = by_token.count()

    alerts_with_z = alerts.filter(F.col("z_score").isNotNull()).count()
    spark.catalog.clearCache()

    # dấu commit của cả lượt: chỉ ghi khi mọi bảng gold đã commit (D5)
    from smbatch.gold import manifest
    from smbatch.ingest.bronze import storage_options_from_env

    snapshot = manifest.Manifest(
        run_id=run_id or time.strftime("%Y%m%dT%H%M%SZ", time.gmtime()),
        silver_version=silver_version,
        silver_min_ts=bounds[0],
        silver_max_ts=bounds[1],
        versions={
            "alerts": _latest_version(spark, alerts_uri),
            "netflow": _latest_version(spark, netflow_uri),
            "netflow_by_token": _latest_version(spark, by_token_uri),
        },
    )
    manifest.write(gold_uri, snapshot, storage_options_from_env())
    retracted = {
        "alerts_retracted": alerts_retracted,
        "netflow_retracted": netflow_retracted,
        "netflow_by_token_retracted": by_token_retracted,
    }
    print(
        f"[gold-batch] alerts={alerts_count} alerts_with_z={alerts_with_z} netflow={netflow_count} "
        f"netflow_by_token={by_token_count} {retracted} {suppressed.as_dict()} "
        f"manifest={snapshot.as_row()}",
        flush=True,
    )
    return {
        "alerts": alerts_count,
        "netflow": netflow_count,
        "netflow_by_token": by_token_count,
        "alerts_with_z": alerts_with_z,
        **retracted,
        **suppressed.as_dict(),
        **registry_stats,
        **baseline_stats,
    }


def _latest_version(spark, uri: str) -> int:
    return DeltaTable.forPath(spark, uri).history(1).select("version").first()[0]


def _to_spark_uri(uri: str) -> str:
    if uri.startswith("s3://"):
        return "s3a://" + uri[len("s3://") :]
    return uri


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="smbatch.gold.job", description="Batch silver → gold (Delta)"
    )
    parser.add_argument(
        "--silver-uri", default=os.environ.get("SILVER_URI", "data/lake/batch/silver/transfers")
    )
    parser.add_argument("--gold-uri", default=os.environ.get("GOLD_URI", DEFAULT_GOLD_URI))
    parser.add_argument("--registry", default=os.environ.get("SEED_ADDRESSES"))
    parser.add_argument("--manual-labels", default=os.environ.get("MANUAL_LABELS"))
    parser.add_argument("--config", default=os.environ.get("GOLD_CONFIG"))
    parser.add_argument(
        "--quality-uri",
        default=os.environ.get("STREAM_QUALITY_URI", "data/lake/batch/silver/quality_runs"),
        help="bảng quality_runs của cổng chất lượng (D6)",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    load_env_file()
    args = build_parser().parse_args(argv)
    from smbatch.ingest.bronze import storage_options_from_env
    from smbatch.lakelock import run_exclusive
    from smbatch.rules import quality_gate
    from smbatch.spark import build_spark_session

    # D6: không tính gold trên silver mà cổng chất lượng đang chặn (kể cả khi chạy tay)
    gate = quality_gate.latest(args.quality_uri, storage_options_from_env())
    if not quality_gate.is_open(gate):
        print(f"[gold-batch] cổng chất lượng BLOCKED ({gate['alerts']}) — không chạy", flush=True)
        return quality_gate.EXIT_QUALITY_GATE

    def job() -> int:
        spark = build_spark_session("sm-gold-batch")
        try:
            run_gold_batch(
                spark,
                args.silver_uri,
                args.gold_uri,
                args.registry,
                args.config,
                args.manual_labels,
            )
        finally:
            spark.stop()
        return 0

    return run_exclusive([args.gold_uri], job)


if __name__ == "__main__":
    sys.exit(main())
