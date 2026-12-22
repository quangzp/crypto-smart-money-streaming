from conftest import BINANCE_HOT, RETAIL, T0, WINTERMUTE, transfer
from fastapi.testclient import TestClient

from smplatform.core.flows import alerts, compute_points, enrich, wallet_views
from smplatform.core.signals import BEARISH, BULLISH, NEUTRAL, classify
from smplatform.serving.api import create_app
from smplatform.serving.repositories.cassandra import buckets_between, partition_bucket
from smplatform.serving.repositories.memory import MemoryRepository
from smplatform.serving.service import MetricsService


def _client(labels, *, reserve_relative: bool = True) -> TestClient:
    rows = []
    for day in range(10):
        for h in range(24):
            ts = T0 + day * 86400 + h * 3600
            rows.append(transfer(RETAIL, BINANCE_HOT, 5 + day, ts))
            rows.append(transfer(BINANCE_HOT, RETAIL, 3, ts + 60))
    rows.append(transfer(WINTERMUTE, BINANCE_HOT, 2000, T0 + 9 * 86400 + 5))
    events = enrich(rows, labels)
    points = compute_points(events)
    points[("price", "all", "1h")] = {T0 + i * 3600: 2000.0 + i for i in range(240)}
    repo = MemoryRepository(
        points, alerts(events), wallet_views(events, labels), reserve_relative=reserve_relative
    )
    return TestClient(create_app(MetricsService(repo, labels), web_dir="/nonexistent"))


def test_summary_has_featured_groups_and_metric_rows(labels):
    body = _client(labels).get("/api/v1/assets/eth/summary").json()
    assert {"onchain", "futures"} <= set(body["featured"])
    row = next(m for m in body["metrics"] if m["id"] == "exchange_netflow")
    assert row["value"] == 24 * (5 + 9) - 24 * 3 + 2000
    assert row["status"] in {BULLISH, NEUTRAL, BEARISH} and len(row["spark_7d"]) > 0


def test_metric_chart_with_price_overlay_and_entities(labels):
    body = (
        _client(labels)
        .get("/api/v1/assets/eth/metrics/exchange_inflow?interval=1d&range=30d")
        .json()
    )
    assert len(body["points"]) == 10 and "price" in body and "Binance" in body["entities"]
    assert _client(labels).get("/api/v1/assets/eth/metrics/nope").status_code == 404


def test_alerts_wallet_and_search(labels):
    c = _client(labels)
    assert c.get("/api/v1/alerts").json()["items"][0]["from_entity"] == "Wintermute"
    w = c.get(f"/api/v1/wallets/{WINTERMUTE}").json()
    assert (
        w["label"]["entity_type"] == "FUND_MM"
        and w["recent_transfers"][0]["counterparty_entity"] == "Binance"
    )
    assert c.get("/api/v1/wallets/0x123").status_code == 422
    assert c.get("/api/v1/search?q=wint").json()[0]["entity_name"] == "Wintermute"


def test_signals():
    assert classify("exchange_netflow", 500, [0, 10, -10, 5, -5, 3, -3, 2]).status == BEARISH
    assert classify("exchange_reserve", 1, [], change_7d_pct=-3).status == BULLISH
    assert classify("funding_rate", -0.01, []).status == BULLISH
    assert classify("whale_alerts", 0, []).status == BULLISH


def test_partition_buckets():
    assert partition_bucket("1h", 1_790_000_000) == "2026-09"
    assert buckets_between("1h", 1_788_000_000, 1_792_000_000) == ["2026-08", "2026-09", "2026-10"]


def test_funds_filter_and_whales(labels):
    c = _client(labels)
    body = c.get("/api/v1/assets/eth/funds?window=30d&funds=Wintermute").json()
    assert [r["entity"] for r in body["rows"]] == ["Wintermute"]
    assert body["rows"][0]["outflow"] == 2000 and body["rows"][0]["to_exchange"] == 2000
    assert body["wallets"][0]["entity_name"] == "Wintermute"
    whales = c.get("/api/v1/whales?limit=3").json()
    assert len(whales) == 3 and whales[0]["entity_name"] == "Binance"
    assert c.get("/api/v1/whales?type=FUND_MM").json()[0]["entity_type"] == "FUND_MM"


def test_exchange_reserve_relative_vs_absolute(labels):
    rel_body = _client(labels, reserve_relative=True).get("/api/v1/assets/eth/summary").json()
    rel = next(m for m in rel_body["metrics"] if m["id"] == "exchange_reserve")
    assert rel["relative"] is True
    assert rel["status"] == NEUTRAL
    assert rel["change_24h_pct"] is None
    assert "ETH trong 7 ngày" in rel["status_reason"]

    abs_body = _client(labels, reserve_relative=False).get("/api/v1/assets/eth/summary").json()
    abs_row = next(m for m in abs_body["metrics"] if m["id"] == "exchange_reserve")
    assert abs_row["relative"] is False
    assert abs_row["change_24h_pct"] is not None
    assert "%" in abs_row["status_reason"]


def test_quiet_24h_counts_as_zero_not_missing(labels):
    ts = [T0 + h * 3600 for h in range(240)]
    events = enrich([transfer(RETAIL, BINANCE_HOT, 5, t) for t in ts], labels)
    repo = MemoryRepository(compute_points(events), alerts(events), wallet_views(events, labels))
    rows = {m["id"]: m for m in MetricsService(repo, labels).summary()["metrics"]}
    assert rows["fund_to_exchange"]["value"] == 0
    assert rows["whale_alerts"]["value"] == 0 and rows["whale_alerts"]["status"] == BULLISH
    empty = MetricsService(MemoryRepository({}, [], wallet_views([], labels)), labels).summary()
    assert next(m for m in empty["metrics"] if m["id"] == "whale_alerts")["value"] is None
