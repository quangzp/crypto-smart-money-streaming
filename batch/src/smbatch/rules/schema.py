"""Schema đầu ra + config + label registry cho rule nghiệp vụ (T2.4, AD8).

Thiết kế đầy đủ: ``docs/design/gold.md``. Ba bảng fact (AD8):

- ``g_alerts`` — Bài toán 1 event-level, MERGE theo ``alert_id`` (= dedup_key).
- ``g_netflow`` — Bài toán 2 tổng USD, grain (entity_key, window_start_ts).
- ``g_netflow_by_token`` — per-token, grain (entity_key, token_symbol,
  window_start_ts); tách bảng theo AD8(1), không có row rollup ``'ALL'``.

Ngưỡng nghiệp vụ đọc từ ``config/gold.yaml`` (AD8-2) — không hard-code.

Bảng tham chiếu ``g_label_registry`` (AD10, T3.3a — ``gold.md`` §1B.1): SCD2 theo event-time,
nguồn = seed list (tạm thay eth-labels tới phase K8s) + nhãn tay + deposit address suy ra.
``g_baseline`` (T3.3b — §1B.2): median/MAD theo (entity, giờ-trong-ngày) để tính ``z_score``.
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from pathlib import Path

import yaml
from pyspark.sql.types import (
    BooleanType,
    DecimalType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from smplatform.rules.quarantine_monitor import QuarantineThresholds

DEFAULT_CONFIG_PATH = "config/gold.yaml"
DEFAULT_SEED_PATH = "config/seed_addresses.yaml"
DEFAULT_MANUAL_LABELS_PATH = "config/manual_labels.yaml"

ENTITY_TYPES = ("FUND_MM", "CEX", "OTHER")
SEVERITIES = ("HIGH", "CRITICAL")
# kho phục vụ có cả ba; gold chỉ có final / retracted (gold.md §2.3)
SIGNAL_STATES = ("provisional", "final", "retracted")
# lý do rút lại (T3.3c): sáu lý do đầu + no_transactions do gold job gán (batch.gold.retract);
# rule_not_met do đối soát Postgres gán cho provisional không có bản final (batch.gold.reconcile)
RETRACT_REASONS = (
    "source_missing",
    "label_changed",
    "same_entity",
    "not_cex_destination",
    "price_revised",
    "below_threshold",
    "no_transactions",
    "rule_not_met",
)
TOKEN_WHITELIST = ("ETH", "USDT", "USDC", "WBTC")
# "seed" tạm đứng chỗ "eth-labels" (gold.md §1B.1) cho tới khi registry nạp eth-labels đầy đủ
LABEL_SOURCES = ("manual", "seed", "deposit_heuristic")

G_LABEL_REGISTRY_SCHEMA = StructType(
    [
        StructField("address", StringType(), False),
        StructField("entity_key", StringType(), False),
        StructField("entity_name", StringType(), False),
        StructField("entity_type", StringType(), False),
        StructField("label_source", StringType(), False),
        StructField("confidence", DoubleType(), False),
        StructField("source_label", StringType(), True),
        StructField("source_tag", StringType(), True),
        StructField("label_version", LongType(), False),
        StructField("valid_from_ts", LongType(), False),
        StructField("valid_to_ts", LongType(), True),
        StructField("is_current", BooleanType(), False),
    ]
)

G_BASELINE_SCHEMA = StructType(
    [
        StructField("entity_key", StringType(), False),
        StructField("hour_of_day", LongType(), False),
        StructField("median_usd", DoubleType(), False),
        StructField("mad_usd", DoubleType(), False),
        StructField("sample_days", LongType(), False),
        StructField("window_days", LongType(), False),
        StructField("computed_through_ts", LongType(), False),
    ]
)

G_ALERTS_SCHEMA = StructType(
    [
        StructField("alert_id", StringType(), False),
        StructField("tx_hash", StringType(), False),
        StructField("log_index", LongType(), False),
        StructField("block_time", LongType(), False),
        StructField("date", StringType(), False),
        StructField("from_address", StringType(), False),
        StructField("from_entity_key", StringType(), False),
        StructField("from_entity_name", StringType(), False),
        StructField("from_entity_type", StringType(), False),
        StructField("to_address", StringType(), False),
        StructField("to_entity_key", StringType(), False),
        StructField("to_entity_name", StringType(), False),
        StructField("to_entity_type", StringType(), False),
        StructField("token_symbol", StringType(), False),
        StructField("amount", DecimalType(38, 18), False),
        StructField("amount_raw", StringType(), False),
        StructField("price_usd", DoubleType(), False),
        StructField("value_usd", DoubleType(), False),
        StructField("threshold_usd", DoubleType(), False),
        StructField("severity", StringType(), False),
        StructField("z_score", DoubleType(), True),
        StructField("detection_rule", StringType(), False),
        StructField("signal_state", StringType(), False),
        StructField("retract_reason", StringType(), True),
        StructField("label_version", LongType(), False),
    ]
)

G_NETFLOW_SCHEMA = StructType(
    [
        StructField("entity_key", StringType(), False),
        StructField("entity_type", StringType(), False),
        StructField("window_start_ts", LongType(), False),
        StructField("window_minutes", LongType(), False),
        StructField("inflow_usd", DoubleType(), False),
        StructField("outflow_usd", DoubleType(), False),
        StructField("netflow_usd", DoubleType(), False),
        StructField("tx_in_count", LongType(), False),
        StructField("tx_out_count", LongType(), False),
        StructField("signal_state", StringType(), False),
        StructField("retract_reason", StringType(), True),
    ]
)

G_NETFLOW_BY_TOKEN_SCHEMA = StructType(
    [
        StructField("entity_key", StringType(), False),
        StructField("entity_type", StringType(), False),
        StructField("token_symbol", StringType(), False),
        StructField("window_start_ts", LongType(), False),
        StructField("window_minutes", LongType(), False),
        StructField("inflow_usd", DoubleType(), False),
        StructField("outflow_usd", DoubleType(), False),
        StructField("netflow_usd", DoubleType(), False),
        StructField("tx_in_count", LongType(), False),
        StructField("tx_out_count", LongType(), False),
        StructField("signal_state", StringType(), False),
        StructField("retract_reason", StringType(), True),
    ]
)

_TRAILING_NUMBER = re.compile(r"\s+\d+$")


def normalize_entity_key(entity_name: str) -> str:
    """``"Binance 14"`` → ``"Binance"`` — cắt hậu tố số của tag gốc (T3.1)."""
    return _TRAILING_NUMBER.sub("", entity_name).strip()


@dataclass(frozen=True)
class GoldConfig:
    alerts_threshold_usd: float
    absolute_critical_usd: float
    z_critical: float
    netflow_window_minutes: int
    netflow_step_minutes: int
    deposit_min_forwards: int
    deposit_window_hours: int
    baseline_window_days: int = 60
    baseline_min_sample_days: int = 7
    quarantine_max_ratio: float = 0.05
    quarantine_reason_max_ratio: float = 0.02
    quarantine_min_records: int = 100
    late_allowed_hours: int = 24

    @property
    def quarantine_thresholds(self) -> QuarantineThresholds:
        return QuarantineThresholds(
            max_ratio=self.quarantine_max_ratio,
            max_reason_ratio=self.quarantine_reason_max_ratio,
            min_records=self.quarantine_min_records,
            allowed_lateness_seconds=self.late_allowed_hours * 3600,
        )

    @property
    def deposit_window_seconds(self) -> int:
        return self.deposit_window_hours * 3600

    @property
    def window_seconds(self) -> int:
        return self.netflow_window_minutes * 60

    @property
    def step_seconds(self) -> int:
        return self.netflow_step_minutes * 60


def load_config(path: str | Path | None = None) -> GoldConfig:
    """Đọc ``config/gold.yaml``; thiếu file → lỗi (cấm ngưỡng ngầm hard-code)."""
    config_path = Path(path or os.environ.get("GOLD_CONFIG", DEFAULT_CONFIG_PATH))
    doc = yaml.safe_load(config_path.read_text(encoding="utf-8"))
    quality = doc.get("quality", {})
    return GoldConfig(
        alerts_threshold_usd=float(doc["alerts"]["threshold_usd"]),
        absolute_critical_usd=float(doc["alerts"]["absolute_critical_usd"]),
        z_critical=float(doc["alerts"]["z_critical"]),
        netflow_window_minutes=int(doc["netflow"]["window_minutes"]),
        netflow_step_minutes=int(doc["netflow"]["step_minutes"]),
        deposit_min_forwards=int(doc["registry"]["deposit_min_forwards"]),
        deposit_window_hours=int(doc["registry"]["deposit_window_hours"]),
        baseline_window_days=int(doc.get("baseline", {}).get("window_days", 60)),
        baseline_min_sample_days=int(doc.get("baseline", {}).get("min_sample_days", 7)),
        quarantine_max_ratio=float(quality.get("quarantine_max_ratio", 0.05)),
        quarantine_reason_max_ratio=float(quality.get("quarantine_reason_max_ratio", 0.02)),
        quarantine_min_records=int(quality.get("quarantine_min_records", 100)),
        late_allowed_hours=int(quality.get("late_allowed_hours", 24)),
    )


@dataclass(frozen=True)
class Label:
    address: str
    entity_name: str
    entity_type: str
    entity_key: str
    source_label: str
    source_tag: str
    label_version: int


def load_registry(path: str | Path | None = None) -> list[Label]:
    """Đọc seed YAML → danh sách label nguồn ``seed`` của label registry (T3.3a)."""
    seed_path = Path(path or os.environ.get("SEED_ADDRESSES", DEFAULT_SEED_PATH))
    return load_label_file(seed_path)


def load_manual_labels(path: str | Path | None = None) -> list[Label]:
    """Nhãn tay ``config/manual_labels.yaml`` (cùng shape seed list); thiếu file → rỗng."""
    manual_path = Path(path or os.environ.get("MANUAL_LABELS", DEFAULT_MANUAL_LABELS_PATH))
    if not manual_path.exists():
        return []
    return load_label_file(manual_path)


def load_label_file(path: str | Path) -> list[Label]:
    doc = yaml.safe_load(Path(path).read_text(encoding="utf-8")) or {}
    labels: list[Label] = []
    for entry in doc.get("addresses") or []:
        name = str(entry["entity_name"])
        labels.append(
            Label(
                address=str(entry["address"]).lower(),
                entity_name=name,
                entity_type=str(entry["entity_type"]),
                entity_key=normalize_entity_key(name),
                source_label=str(entry.get("source_label", "")),
                source_tag=str(entry.get("source_tag", name)),
                label_version=1,
            )
        )
    return labels
