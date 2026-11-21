"""Silver sink — foreachBatch idempotent lên Delta (AD2, T2.3).

Exactly-once = checkpoint của Structured Streaming + sink idempotent: mỗi
micro-batch ghi bằng **Delta MERGE theo khóa tự nhiên**, nên batch bị replay
sau crash (checkpoint chưa commit) không sinh row trùng:

- silver: MERGE ``t.dedup_key = s.dedup_key`` — insert chỉ khi chưa có.
- quarantine: MERGE ``quarantine_key = sha2(payload)`` — record hỏng phản chiếu
  payload gốc nên key ổn định qua replay.

Cả hai bảng Delta, cùng một ``foreachBatch``; partition silver theo ``date``. Kiểm tra + gắn giá
dùng bộ luật chung ``rules.quality`` (bảng giá ``prices_daily`` đọc một lần khi job khởi động).
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from smbatch.rules.quality import SILVER_SCHEMA, classify, parse_raw
from smbatch.rules.quality_gate import RunTotals
from smbatch.rules.quarantine_monitor import (
    QualityAlert,
    QuarantineThresholds,
    evaluate_quarantine,
    late_cutoff,
)


def merge_insert(target: DeltaTable, batch: DataFrame, keys: str | list[str]) -> None:
    """MERGE insert-only theo khóa (1 cột hoặc composite) — sink idempotent."""
    if isinstance(keys, str):
        keys = [keys]
    condition = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    (target.alias("t").merge(batch.alias("s"), condition).whenNotMatchedInsertAll().execute())


def write_batch(
    spark: SparkSession,
    silver_df: DataFrame,
    quarantine_df: DataFrame,
    silver_uri: str,
    quarantine_uri: str,
) -> None:
    """Ghi 1 micro-batch: valid → silver (MERGE dedup_key), invalid → quarantine (MERGE sha2).

    ``dropDuplicates`` trong batch là bắt buộc: Delta MERGE từ chối nhiều source
    row cùng khóa; payload trùng giữ 1 bản (giống nhau nên chọn row nào như nhau).
    """
    silver = silver_df.select(*[f.name for f in SILVER_SCHEMA.fields]).dropDuplicates(["dedup_key"])
    if DeltaTable.isDeltaTable(spark, silver_uri):
        merge_insert(DeltaTable.forPath(spark, silver_uri), silver, "dedup_key")
    else:
        silver.write.format("delta").mode("append").partitionBy("date").save(silver_uri)

    quarantine = quarantine_df.dropDuplicates(["quarantine_key"])
    if not quarantine.isEmpty():
        if DeltaTable.isDeltaTable(spark, quarantine_uri):
            merge_insert(DeltaTable.forPath(spark, quarantine_uri), quarantine, "quarantine_key")
        else:
            quarantine.write.format("delta").mode("append").save(quarantine_uri)


@dataclass(frozen=True)
class BatchQuality:
    """Kết quả giám sát một micro-batch (T3.4): cảnh báo quarantine + dữ liệu đến muộn."""

    rows: int
    quarantined: int
    by_reason: dict[str, int] = field(default_factory=dict)
    alerts: list[QualityAlert] = field(default_factory=list)
    late_rows: int = 0
    late_dates: list[str] = field(default_factory=list)


def report_batch(
    spark: SparkSession,
    silver_df: DataFrame,
    quarantine_df: DataFrame,
    silver_uri: str,
    thresholds: QuarantineThresholds,
) -> BatchQuality:
    """Đo tỉ lệ quarantine theo lý do và bản ghi muộn của batch — gọi **trước** ``write_batch``.

    Muộn = ``block_time`` cũ hơn ``max(block_time)`` đang có ở silver quá ``allowed_lateness``.
    """
    rows = silver_df.count()
    by_reason = {
        r["reason"]: r["n"]
        for r in quarantine_df.groupBy("reason").agg(F.count("*").alias("n")).collect()
    }
    alerts = evaluate_quarantine(rows, by_reason, thresholds)

    late_rows, late_dates = 0, []
    if rows and DeltaTable.isDeltaTable(spark, silver_uri):
        max_bt = spark.read.format("delta").load(silver_uri).agg(F.max("block_time")).first()[0]
        cutoff = late_cutoff(max_bt, thresholds)
        if cutoff is not None:
            late = silver_df.filter(F.col("block_time") < F.lit(cutoff))
            late_rows = late.count()
            if late_rows:
                late_dates = sorted(r["date"] for r in late.select("date").distinct().collect())
    return BatchQuality(rows, sum(by_reason.values()), by_reason, alerts, late_rows, late_dates)


def make_batch_writer(
    spark: SparkSession,
    silver_uri: str,
    quarantine_uri: str,
    prices: DataFrame,
    thresholds: QuarantineThresholds | None = None,
    totals: RunTotals | None = None,
) -> Callable[[DataFrame, int], None]:
    """Trả về hàm foreachBatch(batch_df, batch_id) cho writeStream.

    ``prices``: bảng giá ngày (``PRICES_SCHEMA``) — đọc/cache một lần ở phía gọi.
    ``thresholds``: ngưỡng giám sát T3.4 (mặc định ``QuarantineThresholds()``).
    ``totals``: cộng dồn số liệu cả lượt cho cổng chất lượng (D6, ``rules.quality_gate``).
    """
    thresholds = thresholds or QuarantineThresholds()

    def _write(batch_df: DataFrame, batch_id: int) -> None:
        silver_df, quarantine_df = classify(parse_raw(batch_df), prices)
        rows = silver_df.cache().count()
        quarantined = quarantine_df.cache().count()
        if rows or quarantined:
            quality = report_batch(spark, silver_df, quarantine_df, silver_uri, thresholds)
            write_batch(spark, silver_df, quarantine_df, silver_uri, quarantine_uri)
            if totals is not None:
                totals.add(quality.rows, quality.by_reason, quality.late_rows)
            for alert in quality.alerts:
                print(alert.message(), flush=True)
            if quality.late_rows:
                print(
                    f"[late-data] batch_id={batch_id} late_rows={quality.late_rows} "
                    f"dates={quality.late_dates}",
                    flush=True,
                )
        print(
            f"[silver-sink] batch_id={batch_id} rows={rows} quarantined={quarantined}",
            flush=True,
        )
        silver_df.unpersist()
        quarantine_df.unpersist()

    return _write
