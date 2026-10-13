"""PHÂN TÍCH NÂNG CAO (chạy sau ``daily``): thống kê chuỗi thời gian, MLlib, GraphFrames.

1. Alpha / chuỗi thời gian — netflow sàn có báo trước giá không?
   - Tương quan trễ corr(netflow_t, return_{t+k}), k = 0..3 ngày (window ``lead``)
   - Hit-rate Whale Alert: tỷ lệ alert mà giá ETH 24h sau thấp hơn lúc alert, so với baseline
     (tỷ lệ giờ bất kỳ có giá 24h sau thấp hơn) — tín hiệu chỉ có giá trị nếu vượt baseline
2. MLlib KMeans — phân cụm hành vi ví (khối lượng vào/ra, tần suất, tỷ trọng giao dịch với sàn)
3. GraphFrames — đồ thị ví (đỉnh = địa chỉ, cạnh = dòng tiền):
   - PageRank: ví "trung tâm" của dòng tiền
   - Motif ``(a)-[e1]->(b); (b)-[e2]->(c)``: quỹ → ví trung gian chưa gắn nhãn → sàn trong 6 giờ
     = dump nhiều bước để né cảnh báo trực tiếp (kịch bản ③ của simulator)

Kết quả → Delta ``/lake/gold/analytics_*`` (đọc bởi notebook/báo cáo).
"""

from __future__ import annotations

import logging
import os

from pyspark.ml import Pipeline
from pyspark.ml.clustering import KMeans
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from smplatform.sparkjobs.common import CHECKPOINTS, LAKE, enrich, labels_df, spark_session

log = logging.getLogger("analytics")


def daily_returns(spark: SparkSession) -> tuple[DataFrame, DataFrame]:
    market = spark.read.format("delta").load(f"{LAKE}/bronze/market").where("metric = 'price'")
    hourly = market.groupBy(F.date_trunc("hour", "ts").alias("ts")).agg(
        F.last("value").alias("price")
    )
    daily = hourly.groupBy(F.date_trunc("day", "ts").alias("ts")).agg(
        F.max_by("price", "ts").alias("close")
    )
    w = Window.orderBy("ts")
    daily = daily.withColumn("ret", F.col("close") / F.lag("close").over(w) - 1)
    return hourly, daily


def lag_correlation(spark: SparkSession, daily_px: DataFrame) -> DataFrame:
    netflow = (
        spark.read.format("delta")
        .load(f"{LAKE}/gold/metrics_1d")
        .where("metric = 'exchange_netflow' AND entity = 'all'")
        .select("ts", F.col("value").alias("netflow"))
    )
    joined = netflow.join(
        daily_px, "ts"
    )  # 2 bảng cùng khóa ngày → join (AQE chọn broadcast vì nhỏ)
    w = Window.orderBy("ts")
    rows = []
    for k in range(4):
        r = (
            joined.withColumn("fwd", F.lead("ret", k).over(w))
            .select(F.corr("netflow", "fwd"))
            .first()[0]
        )
        rows.append((k, float(r) if r is not None else None))
    return spark.createDataFrame(rows, "lag_days int, corr_netflow_return double")


def alert_hit_rate(spark: SparkSession, hourly_px: DataFrame) -> DataFrame:
    alerts = (
        spark.read.format("delta")
        .load(f"{LAKE}/gold/alerts")
        .select(F.date_trunc("hour", "ts").alias("ts"))
    )
    w = Window.orderBy("ts")
    px = hourly_px.withColumn(
        "down_24h", (F.lead("price", 24).over(w) < F.col("price")).cast("int")
    )
    base = px.agg(F.avg("down_24h")).first()[0]
    hit = alerts.join(px, "ts").agg(F.avg("down_24h"), F.count("*")).first()
    return spark.createDataFrame(
        [
            (
                float(hit[0]) if hit[0] is not None else None,
                int(hit[1]),
                float(base) if base is not None else None,
            )
        ],
        "alert_hit_rate double, alerts int, baseline_down_rate double",
    )


def wallet_clusters(enriched: DataFrame) -> DataFrame:
    legs = enriched.select(
        F.col("from_address").alias("address"),
        F.lit(0.0).alias("in_usd"),
        F.col("value_usd").alias("out_usd"),
        (F.col("to_type") == "CEX").cast("double").alias("to_cex"),
    ).unionByName(
        enriched.select(
            F.col("to_address").alias("address"),
            F.col("value_usd").alias("in_usd"),
            F.lit(0.0).alias("out_usd"),
            (F.col("from_type") == "CEX").cast("double").alias("to_cex"),
        )
    )
    feats = legs.groupBy("address").agg(
        F.log1p(F.sum("in_usd")).alias("log_in"),
        F.log1p(F.sum("out_usd")).alias("log_out"),
        F.log1p(F.count("*")).alias("log_tx"),
        F.avg("to_cex").alias("cex_share"),
    )
    pipeline = Pipeline(
        stages=[
            VectorAssembler(
                inputCols=["log_in", "log_out", "log_tx", "cex_share"], outputCol="raw"
            ),
            StandardScaler(inputCol="raw", outputCol="features", withMean=True),
            KMeans(
                k=int(os.environ.get("KMEANS_K", "4")),
                seed=42,
                featuresCol="features",
                predictionCol="cluster",
            ),
        ]
    )
    model = pipeline.fit(feats)
    return model.transform(feats).select(
        "address", "cluster", "log_in", "log_out", "log_tx", "cex_share"
    )


def graph_analysis(spark: SparkSession, enriched: DataFrame) -> tuple[DataFrame, DataFrame]:
    from graphframes import GraphFrame  # jar + python package có sẵn trong image Spark

    spark.sparkContext.setCheckpointDir(f"{CHECKPOINTS}/graphframes")
    labels = labels_df(spark)
    addrs = (
        enriched.select(F.col("from_address").alias("id"))
        .union(enriched.select(F.col("to_address").alias("id")))
        .distinct()
    )
    vertices = addrs.join(
        F.broadcast(labels.withColumnRenamed("address", "id")), "id", "left"
    ).fillna({"entity_name": "", "entity_type": "UNKNOWN"})
    edges = enriched.where("token_symbol = 'ETH'").select(
        F.col("from_address").alias("src"),
        F.col("to_address").alias("dst"),
        "ts",
        "value_usd",
        "amount_d",
    )
    g = GraphFrame(vertices, edges)
    pr = (
        g.pageRank(resetProbability=0.15, maxIter=10)
        .vertices.orderBy(F.col("pagerank").desc())
        .limit(50)
    )
    motifs = (
        g.find("(a)-[e1]->(b); (b)-[e2]->(c)")
        .where("a.entity_type = 'FUND_MM' AND b.entity_type = 'UNKNOWN' AND c.entity_type = 'CEX'")
        .where(
            "e2.ts > e1.ts AND e2.ts <= e1.ts + INTERVAL 6 HOURS AND e2.amount_d >= 0.8 * "
            "e1.amount_d"
        )
        .select(
            F.col("a.entity_name").alias("fund"),
            F.col("a.id").alias("fund_address"),
            F.col("b.id").alias("intermediary"),
            F.col("c.entity_name").alias("exchange"),
            F.col("e1.ts").alias("t1"),
            F.col("e2.ts").alias("t2"),
            F.col("e1.amount_d").alias("amount"),
            F.col("e1.value_usd").alias("value_usd"),
        )
    )
    return pr, motifs


def run(spark: SparkSession) -> dict:
    silver = spark.read.format("delta").load(f"{LAKE}/silver/transfers")
    enriched = enrich(silver, labels_df(spark)).cache()
    hourly_px, daily_px = daily_returns(spark)
    outputs = {
        "analytics_lag_corr": lag_correlation(spark, daily_px),
        "analytics_alert_hit_rate": alert_hit_rate(spark, hourly_px),
        "analytics_wallet_clusters": wallet_clusters(enriched),
    }
    pr, motifs = graph_analysis(spark, enriched)
    outputs["analytics_pagerank"] = pr
    outputs["analytics_multihop_dumps"] = motifs
    stats = {}
    for name, df in outputs.items():
        df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
            f"{LAKE}/gold/{name}"
        )
        stats[name] = df.count()
    for row in outputs["analytics_lag_corr"].collect():
        log.info("corr(netflow_t, return_t+%d) = %s", row.lag_days, row.corr_netflow_return)
    log.info("analytics xong: %s", stats)
    return stats


def main() -> None:
    logging.basicConfig(level=logging.INFO)
    print(run(spark_session("smart-money-analytics")))


if __name__ == "__main__":
    main()
