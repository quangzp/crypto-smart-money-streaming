import datetime as dt

import pytest

pyspark = pytest.importorskip("pyspark")
pytest.importorskip("delta")

from conftest import BINANCE_HOT, RETAIL, T0, WINTERMUTE, build_test_spark  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from smplatform.processing.common import gold  # noqa: E402
from smplatform.processing.common.labels import enrich  # noqa: E402


class FakeSql:
    def __init__(self, props):
        self.props, self.statements = props, []

    def sql(self, statement):
        self.statements.append(statement)
        rows = [type("Row", (), {"key": k, "value": v}) for k, v in self.props.items()]
        return type("Result", (), {"collect": lambda _: rows})()


def test_enable_cdf_alters_old_table_once(monkeypatch):
    monkeypatch.setattr(gold, "table_exists", lambda *_: True)
    fake = FakeSql({})
    gold.enable_cdf(fake, "s3a://lake/gold/alerts")
    assert any("SET TBLPROPERTIES" in s for s in fake.statements)


def test_enable_cdf_skips_alter_when_already_enabled(monkeypatch):
    monkeypatch.setattr(gold, "table_exists", lambda *_: True)
    fake = FakeSql({"delta.enableChangeDataFeed": "true"})
    gold.enable_cdf(fake, "s3a://lake/gold/alerts")
    assert not any("SET TBLPROPERTIES" in s for s in fake.statements)


@pytest.fixture(scope="module")
def spark():
    s = build_test_spark()
    yield s
    s.stop()


@pytest.fixture
def labels(spark):
    return spark.createDataFrame(
        [(BINANCE_HOT, "Binance", "CEX"), (WINTERMUTE, "Wintermute", "FUND_MM")],
        "address string, entity_name string, entity_type string",
    )


def rows(spark, items):
    data = [
        (
            "0x" + f"{n:064x}",
            li,
            src,
            dst,
            "ETH",
            str(amt),
            float(amt),
            usd,
            dt.datetime.fromtimestamp(ts, dt.UTC),  # có múi giờ: không phụ thuộc giờ máy chạy
            dt.datetime.fromtimestamp(ts, dt.UTC).date(),
            dt.datetime(2026, 1, 1) + dt.timedelta(seconds=off),
        )
        for n, li, src, dst, amt, usd, ts, off in items
    ]
    return spark.createDataFrame(
        data,
        "tx_hash string, log_index int, from_address string, to_address string, "
        "token_symbol string, amount string, amount_d double, value_usd double, ts timestamp, "
        "date date, ingest_ts timestamp",
    )


def test_clean_keeps_earliest_copy_and_drops_bad_rows(spark):
    batch = rows(
        spark,
        [
            (1, 0, RETAIL, BINANCE_HOT, 1.0, 2000.0, T0, 5),
            (1, 0, RETAIL, BINANCE_HOT, 1.0, 2000.0, T0, 1),  # bản trùng đến sớm hơn
            (2, 0, RETAIL, BINANCE_HOT, 0.0, 0.0, T0, 1),  # amount = 0
        ],
    )
    out = gold.clean(batch).collect()
    assert len(out) == 1 and out[0].ingest_ts == dt.datetime(2026, 1, 1, 0, 0, 1)


def test_new_rows_skips_rows_already_in_silver(spark, tmp_path):
    silver = str(tmp_path / "silver")
    first = rows(spark, [(1, 0, RETAIL, BINANCE_HOT, 1.0, 2000.0, T0, 0)])
    first.write.format("delta").partitionBy("date").save(silver)
    batch = rows(
        spark,
        [
            (1, 0, RETAIL, BINANCE_HOT, 1.0, 2000.0, T0, 0),
            (2, 0, RETAIL, BINANCE_HOT, 2.0, 4000.0, T0, 0),
        ],
    )
    got = [r.tx_hash for r in gold.new_rows(spark, batch, silver).collect()]
    assert got == ["0x" + f"{2:064x}"]


def test_merge_points_is_idempotent(spark, tmp_path):
    path = str(tmp_path / "m")
    ts = dt.datetime(2026, 1, 1)
    df = spark.createDataFrame(
        [("x", "all", ts, 1.0)], "metric string, entity string, ts timestamp, value double"
    )
    gold.merge_points(spark, path, df)
    gold.merge_points(spark, path, df)
    gold.merge_points(spark, path, df.withColumn("value", F.lit(5.0)))
    out = spark.read.format("delta").load(path).collect()
    assert len(out) == 1 and out[0].value == 5.0


def test_late_transfer_updates_old_day_and_reserve(spark, tmp_path, labels):
    silver = str(tmp_path / "silver")
    p1h, p1d = str(tmp_path / "1h"), str(tmp_path / "1d")
    day = 86400

    def run(items):
        batch = gold.new_rows(spark, gold.clean(rows(spark, items)), silver).localCheckpoint()
        batch.write.format("delta").mode("append").partitionBy("date").save(silver)
        dates = [r.date for r in batch.select("date").distinct().collect()]
        gold.refresh_metrics(spark, silver, dates, lambda df: enrich(df, labels), {}, (p1h, p1d))

    run(
        [
            (1, 0, RETAIL, BINANCE_HOT, 10.0, 1.0, T0, 0),
            (2, 0, RETAIL, BINANCE_HOT, 5.0, 1.0, T0 + 2 * day, 0),
        ]
    )
    run([(3, 0, RETAIL, BINANCE_HOT, 7.0, 1.0, T0 + 60, 0)])  # đến trễ, thuộc ngày T0

    def series(metric):
        return {
            r.day: r.value
            for r in spark.read.format("delta")
            .load(p1d)
            .where((F.col("metric") == metric) & (F.col("entity") == "Binance"))
            .select(F.to_date("ts").alias("day"), "value")  # ngày theo UTC của session
            .collect()
        }

    d0 = dt.datetime.fromtimestamp(T0, dt.UTC).date()
    d2 = d0 + dt.timedelta(days=2)
    assert series("exchange_inflow") == {d0: 17.0, d2: 5.0}
    assert series("exchange_reserve") == {d0: 17.0, d2: 22.0}


def test_alerts_merge_is_idempotent(spark, tmp_path, labels):
    path = str(tmp_path / "alerts")
    batch = rows(spark, [(9, 0, WINTERMUTE, BINANCE_HOT, 1000.0, 2_000_000.0, T0, 0)])
    alerts = gold.alert_rows(enrich(batch, labels))
    gold.merge_alerts(spark, path, alerts)
    gold.merge_alerts(spark, path, alerts)
    out = spark.read.format("delta").load(path).collect()
    assert len(out) == 1 and out[0].severity == "HIGH" and out[0].to_entity == "Binance"


def test_fault_injection_silver_committed_before_gold(spark, tmp_path, labels):
    silver = str(tmp_path / "silver_fault")
    alerts_path = str(tmp_path / "alerts_fault")
    batch = rows(spark, [(10, 0, WINTERMUTE, BINANCE_HOT, 1000.0, 3_000_000.0, T0, 0)])
    cleaned = gold.clean(batch).localCheckpoint()
    # Step 1: Silver commit succeeds
    new = gold.new_rows(spark, cleaned, silver).localCheckpoint()
    new.write.format("delta").mode("append").partitionBy("date").save(silver)
    # Simulate crash here before gold.merge_alerts!

    # Step 2: Retry with same batch. new_rows will now be empty!
    retry_new = gold.new_rows(spark, cleaned, silver).localCheckpoint()
    assert retry_new.isEmpty()

    # But downstream processing on cleaned still merges alerts
    enriched = enrich(cleaned, labels)
    alerts = gold.alert_rows(enriched)
    gold.merge_alerts(spark, alerts_path, alerts)

    # Verification: alerts were created despite new being empty on retry
    out = spark.read.format("delta").load(alerts_path).collect()
    assert len(out) == 1 and out[0].value_usd == 3_000_000.0


def test_reconcile_alerts(spark, tmp_path, labels):
    silver = str(tmp_path / "silver_recon")
    alerts_path = str(tmp_path / "alerts_recon")
    batch = rows(spark, [(11, 0, WINTERMUTE, BINANCE_HOT, 2000.0, 5_000_000.0, T0, 0)])
    batch.write.format("delta").partitionBy("date").save(silver)

    # Dry run finds missing alert
    missing_cnt = gold.reconcile_alerts(spark, silver, alerts_path, labels, dry_run=True)
    assert missing_cnt == 1

    # Gold does not exist yet or has not received it
    assert not gold.table_exists(spark, alerts_path)

    # Actual reconciliation
    reconciled_cnt = gold.reconcile_alerts(spark, silver, alerts_path, labels, dry_run=False)
    assert reconciled_cnt == 1

    out = spark.read.format("delta").load(alerts_path).collect()
    assert len(out) == 1 and out[0].value_usd == 5_000_000.0


def test_flow_sums_do_not_depend_on_row_order(spark, labels):
    """I3 (GĐ6): cộng double theo thứ tự khác (lô / file khác) lệch chữ số cuối. Tổng decimal ⇒
    metric gold (giờ, ngày, whale ratio) bằng nhau từng bit dù dữ liệu đến theo thứ tự nào."""
    import random

    rng = random.Random(3)
    items = [
        (n, 0, WINTERMUTE if n % 2 else RETAIL, BINANCE_HOT, rng.uniform(0, 1e4) / 7, 0.0,
         T0 + n * 30, n)
        for n in range(300)
    ]  # fmt: skip
    shuffled = items[:]
    rng.shuffle(shuffled)

    def metrics(data, parts):
        enriched = enrich(rows(spark, data).repartition(parts), labels)
        hourly, daily = gold.flows(enriched)
        out = hourly.unionByName(daily).unionByName(gold.whale_ratio(enriched))
        return sorted(tuple(r) for r in out.collect())

    assert metrics(items, 1) == metrics(shuffled, 7)
