from conftest import (
    BINANCE_COLD,
    BINANCE_HOT,
    COINBASE,
    RETAIL,
    T0,
    WINTERMUTE,
    WINTERMUTE_2,
    transfer,
)

from smplatform.metrics.core import alerts, compute_points, enrich, wallet_views


def test_inflow_outflow_netflow_and_internal_transfers_excluded(labels):
    events = enrich(
        [
            transfer(RETAIL, BINANCE_HOT, 10, T0 + 100),  # nạp Binance
            transfer(BINANCE_HOT, RETAIL, 4, T0 + 200),  # rút khỏi Binance
            transfer(BINANCE_HOT, BINANCE_COLD, 500, T0 + 300),  # nội bộ Binance → bị loại
            transfer(BINANCE_HOT, COINBASE, 7, T0 + 400),  # Binance → Coinbase
        ],
        labels,
    )
    p = compute_points(events)
    day = T0
    assert p[("exchange_inflow", "Binance", "1d")][day] == 10
    assert p[("exchange_outflow", "Binance", "1d")][day] == 4 + 7
    assert p[("exchange_netflow", "Binance", "1d")][day] == 10 - 11
    assert p[("exchange_inflow", "Coinbase", "1d")][day] == 7
    # tổng mọi sàn: chuyển sàn→sàn tính cả 2 chiều, netflow tổng = nạp − rút của retail
    assert p[("exchange_netflow", "all", "1d")][day] == 10 - 4


def test_reserve_is_cumulative_netflow_with_optional_baseline(labels):
    events = enrich(
        [transfer(RETAIL, BINANCE_HOT, 10, T0), transfer(RETAIL, BINANCE_HOT, 5, T0 + 86400)],
        labels,
    )
    rel = compute_points(events)[("exchange_reserve", "Binance", "1d")]
    assert rel == {T0: 10, T0 + 86400: 15}
    abs_ = compute_points(events, baselines={"Binance": 1000})[
        ("exchange_reserve", "Binance", "1d")
    ]
    assert abs_ == {T0: 1010, T0 + 86400: 1015}


def test_whale_ratio_top10_of_daily_inflow(labels):
    rows = [transfer(RETAIL, BINANCE_HOT, 1, T0 + i) for i in range(20)]  # 20 khoản 1 ETH
    rows.append(transfer(RETAIL, BINANCE_HOT, 80, T0 + 100))  # 1 cá voi 80 ETH
    ratio = compute_points(enrich(rows, labels))[("exchange_whale_ratio", "Binance", "1d")][T0]
    assert ratio == (80 + 9) / 100


def test_whale_alert_rule(labels):
    events = enrich(
        [
            transfer(WINTERMUTE, BINANCE_HOT, 1000, T0, price=2000),  # $2M quỹ → sàn: ALERT
            transfer(WINTERMUTE, BINANCE_HOT, 100, T0 + 1, price=2000),  # $200k: dưới ngưỡng
            transfer(WINTERMUTE, WINTERMUTE_2, 9000, T0 + 2, price=2000),  # nội bộ quỹ
            transfer(RETAIL, BINANCE_HOT, 9000, T0 + 3, price=2000),  # không phải quỹ
            transfer(WINTERMUTE, BINANCE_HOT, 6000, T0 + 4, price=2000),  # $12M → CRITICAL
        ],
        labels,
    )
    found = alerts(events)
    assert [a["severity"] for a in found] == ["CRITICAL", "HIGH"]
    assert compute_points(events)[("whale_alerts", "all", "1d")][T0] == 2


def test_dedup_by_tx_hash_and_log_index(labels):
    t = transfer(RETAIL, BINANCE_HOT, 10, T0)
    events = enrich([t, dict(t)], labels)  # cùng transfer đến từ 2 lần poll (2 ví seed)
    assert len(events) == 1


def test_wallet_view_profile_and_counterparties(labels):
    events = enrich(
        [transfer(WINTERMUTE, BINANCE_HOT, 1000, T0), transfer(COINBASE, WINTERMUTE, 300, T0 + 10)],
        labels,
    )
    view = wallet_views(events, labels)[WINTERMUTE]
    assert view.profile["entity_name"] == "Wintermute"
    assert view.profile["out_amount"]["ETH"] == 1000 and view.profile["in_amount"]["ETH"] == 300
    assert view.counterparties[0]["entity_name"] == "Binance"
    assert view.transfers[0]["direction"] == "in"  # mới nhất trước


def test_fund_inflow_outflow_exclude_internal(labels):
    events = enrich(
        [
            transfer(BINANCE_HOT, WINTERMUTE, 300, T0),  # quỹ gom từ sàn
            transfer(WINTERMUTE, RETAIL, 50, T0 + 1),  # quỹ chuyển OTC
            transfer(WINTERMUTE, WINTERMUTE_2, 999, T0 + 2),  # nội bộ quỹ → loại
        ],
        labels,
    )
    p = compute_points(events)
    assert p[("fund_inflow", "Wintermute", "1d")][T0] == 300
    assert p[("fund_outflow", "Wintermute", "1d")][T0] == 50
    assert p[("fund_netflow", "all", "1d")][T0] == 250
