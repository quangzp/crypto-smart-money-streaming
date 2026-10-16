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

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession

from smplatform.rules.quality import SILVER_SCHEMA, classify, parse_raw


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


def make_batch_writer(
    spark: SparkSession,
    silver_uri: str,
    quarantine_uri: str,
    prices: DataFrame,
) -> Callable[[DataFrame, int], None]:
    """Trả về hàm foreachBatch(batch_df, batch_id) cho writeStream.

    ``prices``: bảng giá ngày (``PRICES_SCHEMA``) — đọc/cache một lần ở phía gọi.
    """

    def _write(batch_df: DataFrame, batch_id: int) -> None:
        silver_df, quarantine_df = classify(parse_raw(batch_df), prices)
        rows = silver_df.cache().count()
        quarantined = quarantine_df.cache().count()
        if rows or quarantined:
            write_batch(spark, silver_df, quarantine_df, silver_uri, quarantine_uri)
        print(
            f"[silver-sink] batch_id={batch_id} rows={rows} quarantined={quarantined}",
            flush=True,
        )
        silver_df.unpersist()
        quarantine_df.unpersist()

    return _write
