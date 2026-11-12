from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from smplatform.core.flows import (
    ALERT_THRESHOLD_USD,
    CEX_DEPOSIT,
    CRITICAL_USD,
    EXCHANGE_TYPES,
)


def is_internal() -> Column:
    return (F.col("from_entity") == F.col("to_entity")) & (F.col("from_entity") != "")


def exchange_inflow_cond() -> Column:
    return (F.col("to_type") == "CEX") & (~is_internal() | (F.col("from_type") == CEX_DEPOSIT))


def alert_rule(threshold: float = ALERT_THRESHOLD_USD) -> Column:
    return (
        (F.col("from_type") == "FUND_MM")
        & F.col("to_type").isin(*EXCHANGE_TYPES)
        & (F.col("value_usd") >= threshold)
        & (F.col("from_entity") != F.col("to_entity"))
    )


def severity() -> Column:
    return F.when(F.col("value_usd") >= CRITICAL_USD, "CRITICAL").otherwise("HIGH")


def flow_legs(df: DataFrame) -> DataFrame:
    ext = ~is_internal()
    cex_in = exchange_inflow_cond()
    amt = F.col("amount_d")

    def leg(cond: Column, metric: str, entity: Column, value: Column) -> Column:
        return F.when(
            cond, F.struct(F.lit(metric).alias("metric"), entity.alias("entity"), value.alias("v"))
        )

    legs = F.array(
        leg(cex_in, "exchange_inflow", F.col("to_entity"), amt),
        leg(ext & (F.col("from_type") == "CEX"), "exchange_outflow", F.col("from_entity"), amt),
        leg(cex_in, "exchange_netflow", F.col("to_entity"), amt),
        leg(ext & (F.col("from_type") == "CEX"), "exchange_netflow", F.col("from_entity"), -amt),
        leg(ext & (F.col("to_type") == "FUND_MM"), "fund_inflow", F.col("to_entity"), amt),
        leg(ext & (F.col("from_type") == "FUND_MM"), "fund_outflow", F.col("from_entity"), amt),
        leg(ext & (F.col("to_type") == "FUND_MM"), "fund_netflow", F.col("to_entity"), amt),
        leg(ext & (F.col("from_type") == "FUND_MM"), "fund_netflow", F.col("from_entity"), -amt),
        leg(
            (F.col("from_type") == "FUND_MM") & F.col("to_type").isin(*EXCHANGE_TYPES) & ext,
            "fund_to_exchange",
            F.col("from_entity"),
            amt,
        ),
        leg(alert_rule(), "whale_alerts", F.lit("all"), F.lit(1.0)),
    )
    exploded = (
        df.where(F.col("token_symbol") == "ETH")
        .select("ts", F.explode(legs).alias("leg"))
        .where(F.col("leg").isNotNull())
    )
    return exploded.select(
        "ts",
        F.col("leg.metric").alias("metric"),
        F.explode(F.array_distinct(F.array(F.col("leg.entity"), F.lit("all")))).alias("entity"),
        F.col("leg.v").alias("v"),
    )
