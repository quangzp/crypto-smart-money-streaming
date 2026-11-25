"""Rule alert + netflow windowing (T2.4) — dùng chung cho luồng Batching và real-time.

Pure Spark DataFrame functions — determinism bằng design: chỉ group/sum theo
event-time, **cấm cột wall-clock** (AC T3.2: replay nhanh chậm khác nhau phải
ra row identical). Enrich bằng broadcast label registry (dim nhỏ), as-of theo event-time.

Rule alert (BUSINESS §3.2): FUND_MM → CEX, value_usd ≥ threshold, loại chuyển
nội bộ cùng entity_key. Severity băng AD8(2): CRITICAL khi value ≥ mốc tuyệt
đối HOẶC z ≥ z_critical; HIGH cho phần còn lại.

Netflow (BUSINESS §4.2): NetFlow(E,W) = Inflow − Outflow trên value_usd; cửa sổ
trượt window_minutes/bước step_minutes; AD8(1): 2 grain — tổng USD và per-token
(tách bảng, không row 'ALL').
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

from smbatch.rules.baseline import apply_z_score
from smbatch.rules.schema import (
    G_ALERTS_SCHEMA,
    G_NETFLOW_BY_TOKEN_SCHEMA,
    G_NETFLOW_SCHEMA,
    GoldConfig,
    Label,
)


@dataclass(frozen=True)
class SuppressedStats:
    """Đếm alert bị loại theo lý do — AD8(3): chỉ metric, không bảng.

    Candidate = transfer từ FUND_MM với value ≥ threshold (khoản rút lớn của
    smart money). Phân loại: cùng entity_key → ``same_entity``; đích không
    phải CEX → ``not_cex_destination``; còn lại qua rule ⇒ alert.
    """

    same_entity: int
    not_cex_destination: int

    def as_dict(self) -> dict[str, int]:
        return {
            "suppressed_same_entity": self.same_entity,
            "suppressed_not_cex_destination": self.not_cex_destination,
        }


REGISTRY_COLUMNS = (
    "address",
    "entity_key",
    "entity_name",
    "entity_type",
    "label_version",
    "valid_from_ts",
    "valid_to_ts",
)


def labels_df(spark, labels: list[Label]) -> DataFrame:
    """Danh sách ``Label`` (seed / nhãn tay) → DataFrame registry hiệu lực mọi thời điểm."""
    rows = [
        (
            label.address,
            label.entity_key,
            label.entity_name,
            label.entity_type,
            label.label_version,
            0,
            None,
        )
        for label in labels
    ]
    return spark.createDataFrame(
        rows,
        "address string, entity_key string, entity_name string, entity_type string,"
        " label_version long, valid_from_ts long, valid_to_ts long",
    )


def _as_of(side: str, alias: str) -> Column:
    """Nhãn của ``alias`` áp cho giao dịch nếu cùng địa chỉ và có hiệu lực tại ``block_time``."""
    valid_to = F.col(f"{alias}.valid_to_ts")
    return (
        (F.col(f"s.{side}") == F.col(f"{alias}.address"))
        & (F.col("s.block_time") >= F.col(f"{alias}.valid_from_ts"))
        & (valid_to.isNull() | (F.col("s.block_time") < valid_to))
    )


def enrich(silver_df: DataFrame, registry: DataFrame | list[Label]) -> DataFrame:
    """Silver + label registry hai phía → cột entity from/to (null nếu không có nhãn).

    **As-of theo event-time** (``gold.md`` §1B.1): giao dịch nhận nhãn có hiệu lực tại
    ``block_time`` — ``valid_from_ts ≤ block_time < valid_to_ts`` — nên đổi nhãn không viết lại
    lịch sử. ``registry`` là bảng ``g_label_registry`` (SCD2) hoặc danh sách ``Label`` (hiệu lực
    mọi thời điểm — luồng Real-time dùng bản ``is_current``). Registry nhỏ ⇒ broadcast.
    """
    if not isinstance(registry, DataFrame):
        registry = labels_df(silver_df.sparkSession, registry)
    reg = F.broadcast(registry.select(*REGISTRY_COLUMNS))
    f_reg = reg.alias("freg")
    t_reg = reg.alias("treg")
    return (
        silver_df.alias("s")
        .join(f_reg, _as_of("from_address", "freg"), "left")
        .join(t_reg, _as_of("to_address", "treg"), "left")
        .select(
            "s.*",
            F.col("freg.entity_key").alias("from_entity_key"),
            F.col("freg.entity_name").alias("from_entity_name"),
            F.col("freg.entity_type").alias("from_entity_type"),
            F.col("freg.label_version").alias("label_version"),
            F.col("treg.entity_key").alias("to_entity_key"),
            F.col("treg.entity_name").alias("to_entity_name"),
            F.col("treg.entity_type").alias("to_entity_type"),
        )
    )


def _severity(value_usd: Column, z_score: Column, config: GoldConfig) -> Column:
    is_critical = (value_usd >= F.lit(config.absolute_critical_usd)) | (
        z_score >= F.lit(config.z_critical)
    )
    return F.when(is_critical, F.lit("CRITICAL")).otherwise(F.lit("HIGH"))


def build_alerts(
    enriched_df: DataFrame, config: GoldConfig, baseline: DataFrame | None = None
) -> tuple[DataFrame, SuppressedStats]:
    """Enriched silver → (g_alerts DataFrame theo G_ALERTS_SCHEMA, stats bị loại).

    Candidate = FUND_MM && value ≥ threshold; loại same-entity rồi loại đích
    không phải CEX; phần còn lại là alert (BUSINESS §3.2). ``baseline`` = ``g_baseline`` (T3.3b):
    điền ``z_score``; ``None`` hoặc entity-giờ chưa đủ lịch sử ⇒ ``z_score`` null ⇒ severity
    chỉ theo băng tuyệt đối.
    """
    value = F.col("value_usd")
    candidates = enriched_df.filter(
        (F.col("from_entity_type") == F.lit("FUND_MM"))
        & (value >= F.lit(config.alerts_threshold_usd))
    )
    triggered = candidates.filter(
        (F.col("from_entity_key") != F.col("to_entity_key"))
        & (F.col("to_entity_type") == F.lit("CEX"))
    )
    triggered = apply_z_score(triggered, baseline, config)
    z_score = F.col("z_score")
    severity = _severity(value, z_score, config)
    alerts = (
        triggered.withColumn("alert_id", F.concat_ws(":", F.col("tx_hash"), F.col("log_index")))
        .withColumn("date", F.substring(F.from_unixtime(F.col("block_time")), 1, 10))
        .withColumn("threshold_usd", F.lit(float(config.alerts_threshold_usd)))
        .withColumn("severity", severity)
        .withColumn(
            "detection_rule",
            F.when(
                (F.col("severity") == F.lit("CRITICAL"))
                & z_score.isNotNull()
                & (z_score >= F.lit(config.z_critical))
                & (value < F.lit(config.absolute_critical_usd)),
                F.lit("adaptive_zscore"),
            ).otherwise(F.lit("static_threshold")),
        )
        .withColumn("signal_state", F.lit("final"))
        .withColumn("retract_reason", F.lit(None).cast("string"))
        .select(*[f.name for f in G_ALERTS_SCHEMA.fields])
    )
    stats = SuppressedStats(
        same_entity=candidates.filter(F.col("from_entity_key") == F.col("to_entity_key")).count(),
        not_cex_destination=candidates.filter(
            (F.col("from_entity_key") != F.col("to_entity_key"))
            & (F.col("to_entity_type") != F.lit("CEX"))
        ).count(),
    )
    return alerts, stats


def _window_starts(ts: Column, config: GoldConfig) -> Column:
    """Event tại τ góp vào mọi start trên lưới step với start ∈ (τ−W, τ] ⇒ đúng W/step start.

    Cửa sổ [start, start+W) chứa τ ⇔ start ≤ τ < start+W. Start nhỏ nhất là bội của step
    LỚN HƠN τ−W: ``floor((τ−W)/step)·step + step``. (Bản cũ lấy ``floor((τ−W+1)/step)·step``
    thấp hơn một bước khi τ không nằm đúng lưới ⇒ gán nhầm vào cửa sổ không chứa τ.)
    """
    lower = (
        F.floor((ts - config.window_seconds) / config.step_seconds) * config.step_seconds
        + config.step_seconds
    )
    upper = F.floor(ts / config.step_seconds) * config.step_seconds
    return F.explode(F.sequence(lower, upper, F.lit(config.step_seconds))).alias("window_start_ts")


def _netflow(enriched_df: DataFrame, config: GoldConfig, by_token: bool) -> DataFrame:
    side_cols = (
        [
            F.col("to_entity_key").alias("entity_key"),
            F.col("to_entity_type").alias("entity_type"),
            F.lit("in").alias("side"),
        ]
        if not by_token
        else [
            F.col("to_entity_key").alias("entity_key"),
            F.col("to_entity_type").alias("entity_type"),
            F.col("token_symbol").alias("token_symbol"),
            F.lit("in").alias("side"),
        ]
    )
    to_side = enriched_df.filter(F.col("to_entity_key").isNotNull()).select(
        *side_cols,
        F.col("value_usd"),
        F.col("block_time"),
    )
    from_side_cols = (
        [
            F.col("from_entity_key").alias("entity_key"),
            F.col("from_entity_type").alias("entity_type"),
            F.lit("out").alias("side"),
        ]
        if not by_token
        else [
            F.col("from_entity_key").alias("entity_key"),
            F.col("from_entity_type").alias("entity_type"),
            F.col("token_symbol").alias("token_symbol"),
            F.lit("out").alias("side"),
        ]
    )
    from_side = enriched_df.filter(F.col("from_entity_key").isNotNull()).select(
        *from_side_cols,
        F.col("value_usd"),
        F.col("block_time"),
    )
    contrib = to_side.unionByName(from_side).withColumn(
        "window_start_ts", _window_starts(F.col("block_time"), config)
    )
    group_keys = ["entity_key", "entity_type"]
    if by_token:
        group_keys.append("token_symbol")
    group_keys.append("window_start_ts")
    is_in = F.col("side") == F.lit("in")
    grouped = (
        contrib.groupBy(*group_keys)
        .agg(
            _decimal_sum(F.when(is_in, F.col("value_usd"))).alias("inflow_dec"),
            _decimal_sum(F.when(~is_in, F.col("value_usd"))).alias("outflow_dec"),
            F.sum(F.when(is_in, F.lit(1)).otherwise(0)).alias("tx_in_count"),
            F.sum(F.when(~is_in, F.lit(1)).otherwise(0)).alias("tx_out_count"),
        )
        .withColumn("inflow_usd", F.col("inflow_dec").cast("double"))
        .withColumn("outflow_usd", F.col("outflow_dec").cast("double"))
        .withColumn("netflow_usd", (F.col("inflow_dec") - F.col("outflow_dec")).cast("double"))
        .withColumn("window_minutes", F.lit(config.netflow_window_minutes))
        .withColumn("signal_state", F.lit("final"))
        .withColumn("retract_reason", F.lit(None).cast("string"))
    )
    schema = G_NETFLOW_BY_TOKEN_SCHEMA if by_token else G_NETFLOW_SCHEMA
    return grouped.select(*[f.name for f in schema.fields])


# Tổng tiền tính bằng decimal rồi mới về double: cộng double phụ thuộc thứ tự (cách chia file /
# partition của silver) ⇒ lệch chữ số cuối giữa hai lần chạy cùng dữ liệu — drill DD3 bắt được
# sau khi silver bị giết rồi chạy lại. Decimal(38, 18) cộng chính xác ⇒ gold identical (I3).
USD_SUM_TYPE = DecimalType(38, 18)


def _decimal_sum(col: Column) -> Column:
    """``sum`` không phụ thuộc thứ tự; null (bên không có) ⇒ 0."""
    return F.coalesce(F.sum(col.cast(USD_SUM_TYPE)), F.lit(0).cast(USD_SUM_TYPE))


def exact_sum_usd(col: Column) -> Column:
    """Tổng USD tất định, kiểu double (dùng cho mọi tổng tiền của gold)."""
    return _decimal_sum(col).cast("double")


def build_netflow(enriched_df: DataFrame, config: GoldConfig) -> DataFrame:
    """g_netflow — tổng USD per (entity_key, window_start_ts)."""
    return _netflow(enriched_df, config, by_token=False)


def build_netflow_by_token(enriched_df: DataFrame, config: GoldConfig) -> DataFrame:
    """g_netflow_by_token — per (entity_key, token_symbol, window_start_ts), AD8(1)."""
    return _netflow(enriched_df, config, by_token=True)
