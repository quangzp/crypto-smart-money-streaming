"""Schema đầu ra + config + label registry cho rule nghiệp vụ (T2.4, AD8).

Thiết kế đầy đủ: ``docs/design/gold.md``. Ba bảng fact (AD8):

- ``g_alerts`` — Bài toán 1 event-level, MERGE theo ``alert_id`` (= dedup_key).
- ``g_netflow`` — Bài toán 2 tổng USD, grain (entity_key, window_start_ts).
- ``g_netflow_by_token`` — per-token, grain (entity_key, token_symbol,
  window_start_ts); tách bảng theo AD8(1), không có row rollup ``'ALL'``.

Ngưỡng nghiệp vụ đọc từ ``config/gold.yaml`` (AD8-2) — không hard-code.
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from pathlib import Path

import yaml
from pyspark.sql.types import (
    DecimalType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
)

DEFAULT_CONFIG_PATH = "config/gold.yaml"
DEFAULT_SEED_PATH = "config/seed_addresses.yaml"

ENTITY_TYPES = ("FUND_MM", "CEX", "OTHER")
SEVERITIES = ("HIGH", "CRITICAL")
SIGNAL_STATES = ("provisional", "final")
TOKEN_WHITELIST = ("ETH", "USDT", "USDC", "WBTC")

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
    return GoldConfig(
        alerts_threshold_usd=float(doc["alerts"]["threshold_usd"]),
        absolute_critical_usd=float(doc["alerts"]["absolute_critical_usd"]),
        z_critical=float(doc["alerts"]["z_critical"]),
        netflow_window_minutes=int(doc["netflow"]["window_minutes"]),
        netflow_step_minutes=int(doc["netflow"]["step_minutes"]),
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
    """Đọc seed YAML → danh sách label (dim cho enrich, broadcast join)."""
    seed_path = Path(path or os.environ.get("SEED_ADDRESSES", DEFAULT_SEED_PATH))
    doc = yaml.safe_load(seed_path.read_text(encoding="utf-8"))
    labels: list[Label] = []
    for entry in doc["addresses"]:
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
