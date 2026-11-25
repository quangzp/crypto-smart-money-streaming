"""Label registry v2 — ``g_label_registry`` SCD2 theo event-time (T3.3a, AD10, ``gold.md`` §1B.1).

Nguồn nhãn (ưu tiên giảm dần): nhãn tay ``config/manual_labels.yaml`` → seed list
``config/seed_addresses.yaml`` (tạm đứng chỗ eth-labels tới phase K8s) → deposit address suy ra
từ silver (``heuristic.deposit_labels``). Mỗi lần chạy tính tập nhãn mong muốn rồi gộp SCD2 vào
bảng hiện có:

- address mới → version 1, ``valid_from_ts`` = 0 (seed/tay) hoặc thời điểm đạt ngưỡng (deposit);
- nhãn đổi (``entity_key/name/type`` hoặc ``label_source``) → đóng bản cũ (``valid_to_ts``) + thêm
  version mới từ cùng mốc; ``confidence``/``source_*`` đổi thì cập nhật tại chỗ (không tạo version);
- address không còn trong tập mong muốn → đóng bản hiện hành.

Mốc đổi nhãn theo **event-time**: deposit dùng thời điểm đạt ngưỡng; seed/tay dùng ``as_of`` =
``block_time`` lớn nhất trong silver + 1. Bảng ghi **nguyên khối** (overwrite một version Delta)
và chỉ ghi khi nội dung đổi — stream nạp lại theo version Delta (T3.1) không bị đánh thức thừa.

Chạy riêng:
    python -m smbatch.registry.job --silver-uri data/lake/batch/silver/transfers \
        --gold-uri data/lake/batch/gold
(``batch.gold.job`` tự làm mới registry trước khi tính gold.)
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from smbatch.envfile import load_env_file
from smbatch.registry.heuristic import deposit_labels
from smbatch.rules.schema import (
    G_LABEL_REGISTRY_SCHEMA,
    GoldConfig,
    Label,
    load_config,
    load_manual_labels,
    load_registry,
)
from smbatch.spark import to_spark_uri

REGISTRY_TABLE = "label_registry"
VERSIONED = ("entity_key", "entity_name", "entity_type", "label_source")
IN_PLACE = ("confidence", "source_label", "source_tag")
COLUMNS = tuple(f.name for f in G_LABEL_REGISTRY_SCHEMA.fields)


def registry_uri(gold_uri: str) -> str:
    return f"{gold_uri.rstrip('/')}/{REGISTRY_TABLE}"


def base_labels(seed: list[Label], manual: list[Label]) -> list[dict]:
    """Nhãn gốc (tay ghi đè seed cùng địa chỉ) ở dạng hàng mong muốn của registry."""
    rows: dict[str, dict] = {}
    for source, labels in (("seed", seed), ("manual", manual)):
        for label in labels:
            rows[label.address] = {
                "address": label.address,
                "entity_key": label.entity_key,
                "entity_name": label.entity_name,
                "entity_type": label.entity_type,
                "label_source": source,
                "confidence": 1.0,
                "source_label": label.source_label or None,
                "source_tag": label.source_tag or None,
                "valid_from_ts": 0,
            }
    return list(rows.values())


def scd2_merge(history: list[dict], desired: list[dict], as_of: int) -> list[dict]:
    """Gộp tập nhãn mong muốn vào lịch sử SCD2; trả về toàn bộ lịch sử mới (đã sort)."""
    rows = [dict(row) for row in history]
    current = {row["address"]: row for row in rows if row["is_current"]}
    latest_version: dict[str, int] = {}
    for row in rows:
        latest_version[row["address"]] = max(
            latest_version.get(row["address"], 0), row["label_version"]
        )
    wanted = {row["address"]: row for row in desired}

    def new_version(want: dict, valid_from: int) -> dict:
        address = want["address"]
        latest_version[address] = latest_version.get(address, 0) + 1
        return {
            **{c: want.get(c) for c in COLUMNS if c in want},
            "label_version": latest_version[address],
            "valid_from_ts": valid_from,
            "valid_to_ts": None,
            "is_current": True,
        }

    for address, want in wanted.items():
        cur = current.get(address)
        if cur is None:
            closed_until = max(
                (r["valid_to_ts"] for r in rows if r["address"] == address and r["valid_to_ts"]),
                default=0,
            )
            rows.append(new_version(want, max(int(want["valid_from_ts"]), closed_until)))
            continue
        if all(cur[c] == want[c] for c in VERSIONED):
            for c in IN_PLACE:
                cur[c] = want.get(c)
            continue
        change = (
            int(want["valid_from_ts"]) if want["label_source"] == "deposit_heuristic" else as_of
        )
        change = max(change, cur["valid_from_ts"] + 1)
        cur["valid_to_ts"], cur["is_current"] = change, False
        rows.append(new_version(want, change))
    for address, cur in current.items():
        if address not in wanted:
            cur["valid_to_ts"] = max(as_of, cur["valid_from_ts"] + 1)
            cur["is_current"] = False
    return sorted(
        ({c: row.get(c) for c in COLUMNS} for row in rows),
        key=lambda r: (r["address"], r["label_version"]),
    )


def _read_history(spark: SparkSession, uri: str) -> list[dict]:
    if not DeltaTable.isDeltaTable(spark, uri):
        return []
    return [row.asDict() for row in spark.read.format("delta").load(uri).collect()]


def refresh_registry(
    spark: SparkSession,
    silver_df: DataFrame,
    gold_uri: str,
    config: GoldConfig,
    seed_path: str | Path | None = None,
    manual_path: str | Path | None = None,
) -> tuple[DataFrame, dict[str, int]]:
    """Làm mới ``g_label_registry`` từ silver + nhãn gốc; trả về (bảng registry, thống kê)."""
    base = base_labels(load_registry(seed_path), load_manual_labels(manual_path))
    base_df = spark.createDataFrame(
        [(r["address"], r["entity_key"], r["entity_name"], r["entity_type"]) for r in base],
        "address string, entity_key string, entity_name string, entity_type string",
    )
    deposits = [
        {**row.asDict(), "source_label": None, "source_tag": None}
        for row in deposit_labels(silver_df, base_df, config).collect()
    ]
    max_time = silver_df.agg(F.max("block_time")).first()[0]
    as_of = int(max_time) + 1 if max_time is not None else 0

    uri = to_spark_uri(registry_uri(gold_uri))
    history = _read_history(spark, uri)
    merged = scd2_merge(history, base + deposits, as_of)
    changed = sorted(history, key=lambda r: (r["address"], r["label_version"])) != merged
    table = spark.createDataFrame(
        [tuple(row[c] for c in COLUMNS) for row in merged], G_LABEL_REGISTRY_SCHEMA
    )
    if changed:
        table.write.format("delta").mode("overwrite").save(uri)
    current = [r for r in merged if r["is_current"]]
    stats = {
        "registry_current": len(current),
        "registry_deposit": sum(r["label_source"] == "deposit_heuristic" for r in current),
        "registry_versions": len(merged),
        "registry_written": int(changed),
    }
    print(f"[label-registry] {stats}", flush=True)
    return table, stats


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="smbatch.registry.job", description="Label registry v2 (SCD2)"
    )
    parser.add_argument(
        "--silver-uri", default=os.environ.get("SILVER_URI", "data/lake/batch/silver/transfers")
    )
    parser.add_argument("--gold-uri", default=os.environ.get("GOLD_URI", "data/lake/batch/gold"))
    parser.add_argument("--registry", default=os.environ.get("SEED_ADDRESSES"))
    parser.add_argument("--manual-labels", default=os.environ.get("MANUAL_LABELS"))
    parser.add_argument("--config", default=os.environ.get("GOLD_CONFIG"))
    return parser


def main(argv: list[str] | None = None) -> int:
    load_env_file()
    args = build_parser().parse_args(argv)
    from smbatch.spark import build_spark_session

    spark = build_spark_session("sm-label-registry")
    try:
        silver_df = spark.read.format("delta").load(to_spark_uri(args.silver_uri))
        refresh_registry(
            spark,
            silver_df,
            args.gold_uri,
            load_config(args.config),
            args.registry,
            args.manual_labels,
        )
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
