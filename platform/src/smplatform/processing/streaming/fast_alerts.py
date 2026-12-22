"""Đường cảnh báo nhanh: ``transfers.v1`` → lọc stateless → ``alerts.v1``.

Đường cũ phải đợi lô ``silver_gold`` (khử trùng với toàn bộ silver, tính lại chỉ số theo ngày,
MERGE gold) rồi ``alert-relay`` đọc CDF mới tới Kafka, mất hàng phút. Ở đây chỉ còn: khử trùng
trong watermark, broadcast join nhãn, lọc theo luật cảnh báo, ghi thẳng Kafka.

Cảnh báo ở đây là bản *provisional*. Bản trong gold vẫn được relay đẩy sau, và vì ``alert_id`` chỉ
phụ thuộc ``(chain_id, tx_hash, log_index, loại)``, ledger của notifier coi hai bản là một nên
Discord không nhận trùng.
"""

from __future__ import annotations

import datetime as dt
import logging
import os
from typing import TYPE_CHECKING

from smplatform.core.alert_event import AlertEventV1, compute_alert_id
from smplatform.core.flows import ALERT_THRESHOLD_USD, CRITICAL_USD

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

log = logging.getLogger("fast_alerts")

ENABLED = os.environ.get("FAST_ALERTS", "1") == "1"
TRIGGER = os.environ.get("FAST_ALERT_TRIGGER", "2 seconds")
THRESHOLD_USD = float(os.environ.get("FAST_ALERT_THRESHOLD_USD", ALERT_THRESHOLD_USD))
WATERMARK = os.environ.get("FAST_ALERT_WATERMARK", "30 minutes")
TOPIC = os.environ.get("KAFKA_ALERT_TOPIC", "alerts.v1")
DATASET_ID = os.environ.get("DATASET_ID", "ethereum-mainnet")
CHAIN_ID = int(os.environ.get("CHAIN_ID", "1"))
# Chỉ dữ liệu đọc trực tiếp từ chain mới là "live"; simulator / replay không được lên kênh live.
LIVE_SOURCES = frozenset({"rpc"})
ALERT_TYPE = "whale_to_exchange"
# "fund_to_exchange" (mặc định) = luật nghiệp vụ, giống gold. "any_to_exchange" = luật demo: mọi ví
# không phải sàn chuyển vào sàn. Ví quỹ → sàn rất hiếm trên chain (vài lần/ngày) nên buổi demo ngắn
# gần như không thấy tin; luật demo vẫn dùng giao dịch thật, chỉ nới điều kiện bên gửi.
RULE = os.environ.get("FAST_ALERT_RULE", "fund_to_exchange")
RULES = ("fund_to_exchange", "any_to_exchange")


def _fmt_amount(v: object) -> str:
    return f"{v:.6f}" if isinstance(v, float) else str(v or "0")


def _fmt_usd(v: object) -> str:
    return f"{v:.2f}" if isinstance(v, float) else str(v or "0")


def _dataset(source: str, rule: str) -> str:
    base = DATASET_ID if source in LIVE_SOURCES else f"{source or 'unknown'}-stream"
    # Footer Discord in dataset_id: ghi rõ khi tin đến từ luật demo để không nhầm với luật thật.
    return base if rule == "fund_to_exchange" else f"{base} • luật demo: mọi ví → sàn"


def event_dict(
    row: dict, detected_at: dt.datetime, chain_id: int = CHAIN_ID, rule: str = RULE
) -> dict:
    """Một dòng đã enrich + lọc → dict đúng contract ``AlertEventV1``.

    ``event_time`` lấy từ ``block_time`` (epoch giây) chứ không từ cột timestamp của Spark, để
    không phụ thuộc múi giờ của JVM khi ``collect()``.
    """
    tx_hash = str(row.get("tx_hash") or "").lower()
    log_index = int(row.get("log_index") or 0)
    event_time = dt.datetime.fromtimestamp(int(row["block_time"]), dt.UTC)
    value_usd = float(row.get("value_usd") or 0.0)
    source = str(row.get("source") or "")
    return {
        "schema_version": 1,
        "alert_id": compute_alert_id(chain_id, tx_hash, log_index, ALERT_TYPE),
        "alert_type": ALERT_TYPE,
        "rule_version": "v1" if rule == "fund_to_exchange" else f"v1-demo-{rule}",
        "chain_id": chain_id,
        "tx_hash": tx_hash,
        "log_index": log_index,
        "event_time": event_time.isoformat(),
        "detected_at": detected_at.astimezone(dt.UTC).isoformat(),
        "from_address": str(row.get("from_address") or "").lower(),
        "from_entity": row.get("from_entity") or None,
        "to_address": str(row.get("to_address") or "").lower(),
        "to_entity": row.get("to_entity") or None,
        "token": str(row.get("token_symbol") or "ETH"),
        "amount": _fmt_amount(row.get("amount_d")),
        "value_usd": _fmt_usd(value_usd),
        "severity": "CRITICAL" if value_usd >= CRITICAL_USD else "HIGH",
        "source_mode": "live" if source in LIVE_SOURCES else "replay",
        "dataset_id": _dataset(source, rule),
        "source_commit_version": None,
    }


def kafka_records(
    rows: list[dict], detected_at: dt.datetime, rule: str = RULE
) -> list[tuple[str, str]]:
    """Kiểm contract từng dòng; dòng lỗi làm hỏng cả lô để checkpoint không vượt qua nó."""
    out = []
    for row in rows:
        event = AlertEventV1(**event_dict(row, detected_at, rule=rule))
        out.append((event.alert_id, event.model_dump_json()))
    return out


def alert_candidates(
    transfers: DataFrame,
    labels: DataFrame,
    threshold: float = THRESHOLD_USD,
    watermark: str = WATERMARK,
    rule: str = RULE,
) -> DataFrame:
    """Lọc stateless (trừ khử trùng trong watermark) các giao dịch vào sàn vượt ngưỡng."""
    from pyspark.sql import functions as F

    from smplatform.core.flows import EXCHANGE_TYPES
    from smplatform.processing.common.gold import KEY
    from smplatform.processing.common.labels import enrich
    from smplatform.processing.common.rules import alert_rule

    if rule not in RULES:
        raise ValueError(f"FAST_ALERT_RULE không hợp lệ: {rule} (chọn {RULES})")
    if rule == "fund_to_exchange":
        cond = alert_rule(threshold)
    else:
        # Bỏ ví sàn và ví nạp của sàn ở bên gửi: đó là sàn tự gom / chuyển ví, không phải cá voi.
        cond = (
            F.col("to_type").isin(*EXCHANGE_TYPES)
            & ~F.col("from_type").isin(*EXCHANGE_TYPES)
            & (F.col("value_usd") >= threshold)
        )

    base = (
        transfers.where(F.col("tx_hash").isNotNull() & (F.col("amount_d") > 0))
        # Bỏ sớm dòng nhỏ trước khi join: phần lớn giao dịch dưới ngưỡng.
        .where(F.col("value_usd") >= threshold)
    )
    # dropDuplicatesWithinWatermark chỉ chạy trên streaming; dữ liệu tĩnh dùng dropDuplicates.
    if transfers.isStreaming:
        base = base.withWatermark("ts", watermark).dropDuplicatesWithinWatermark(KEY)
    else:
        base = base.dropDuplicates(KEY)
    return (
        enrich(base, labels)
        .where(cond)
        .select(
            "tx_hash",
            "log_index",
            "block_time",
            "token_symbol",
            "amount_d",
            "value_usd",
            "from_address",
            "from_entity",
            "to_address",
            "to_entity",
            "source",
            "ingest_ts",
        )
    )


def publish_batch(spark: SparkSession, bootstrap: str, topic: str = TOPIC):
    """Hàm ``foreachBatch``: collect (lô đã lọc rất nhỏ) rồi ghi Kafka, key = ``alert_id``."""

    def run(batch: DataFrame, batch_id: int) -> None:
        rows = [r.asDict() for r in batch.collect()]
        if not rows:
            return
        now = dt.datetime.now(dt.UTC)
        records = kafka_records(rows, now)
        (
            spark.createDataFrame(records, "key string, value string")
            .write.format("kafka")
            .option("kafka.bootstrap.servers", bootstrap)
            .option("topic", topic)
            .save()
        )
        lags = [now.timestamp() - int(r["block_time"]) for r in rows]
        log.info(
            "fast_alerts lô %d: publish %d cảnh báo lên %s, trễ từ block max=%.1fs min=%.1fs",
            batch_id,
            len(records),
            topic,
            max(lags),
            min(lags),
        )

    return run
