import datetime as dt

from smplatform.core.alert_event import AlertEventV1
from smplatform.notifications.config import NotificationConfig
from smplatform.notifications.policy import evaluate_policy


def make_event(
    usd: str = "2000000",
    severity: str = "HIGH",
    source_mode: str = "live",
    token: str = "ETH",
    from_entity: str = "Wintermute",
    to_entity: str = "Binance",
    event_time: str | None = None,
) -> AlertEventV1:
    return AlertEventV1(
        tx_hash="0x" + "1" * 64,
        log_index=0,
        event_time=event_time or dt.datetime.now(dt.UTC).isoformat(),
        detected_at=dt.datetime.now(dt.UTC).isoformat(),
        from_address="0x" + "a" * 40,
        from_entity=from_entity,
        to_address="0x" + "b" * 40,
        to_entity=to_entity,
        token=token,
        amount="1000",
        value_usd=usd,
        severity=severity,
        source_mode=source_mode,
    )


def test_policy_allowed():
    config = NotificationConfig()
    event = make_event()
    res = evaluate_policy(event, config)
    assert res.allowed is True
    assert res.reason == "ok"


def test_policy_mode_isolation():
    # Live config rejects demo event
    config = NotificationConfig(notification_mode="live")
    event_demo = make_event(source_mode="demo")
    res = evaluate_policy(event_demo, config)
    assert res.allowed is False
    assert "mismatch_source_mode" in res.reason

    # Demo config rejects live event
    config_demo = NotificationConfig(notification_mode="demo")
    event_live = make_event(source_mode="live")
    res2 = evaluate_policy(event_live, config_demo)
    assert res2.allowed is False
    assert "mismatch_source_mode" in res2.reason


def test_policy_min_usd_filter():
    config = NotificationConfig(discord_min_usd=5_000_000.0)
    event = make_event(usd="2000000")
    res = evaluate_policy(event, config)
    assert res.allowed is False
    assert "below_min_usd" in res.reason


def test_policy_severity_filter():
    config = NotificationConfig(discord_severities=["CRITICAL"])
    event = make_event(severity="HIGH")
    res = evaluate_policy(event, config)
    assert res.allowed is False
    assert "severity_not_allowed" in res.reason


def test_policy_token_filter():
    config = NotificationConfig(discord_tokens=["USDT", "WBTC"])
    event = make_event(token="ETH")
    res = evaluate_policy(event, config)
    assert res.allowed is False
    assert "token_not_allowed" in res.reason


def test_policy_entity_filter():
    config = NotificationConfig(discord_entities=["Jump Trading"])
    event = make_event(from_entity="Wintermute", to_entity="Binance")
    res = evaluate_policy(event, config)
    assert res.allowed is False
    assert "entity_not_allowed" in res.reason

    event2 = make_event(from_entity="Jump Trading", to_entity="Binance")
    assert evaluate_policy(event2, config).allowed is True


def test_policy_freshness_filter():
    config = NotificationConfig(max_event_age_seconds=900, notification_mode="live")
    now = dt.datetime(2026, 11, 1, 12, 0, 0, tzinfo=dt.UTC)
    old_time = (now - dt.timedelta(seconds=1000)).isoformat()
    old_event = make_event(event_time=old_time)

    res = evaluate_policy(old_event, config, now=now)
    assert res.allowed is False
    assert "stale" in res.reason

    fresh_time = (now - dt.timedelta(seconds=200)).isoformat()
    fresh_event = make_event(event_time=fresh_time)
    res2 = evaluate_policy(fresh_event, config, now=now)
    assert res2.allowed is True


def test_replay_accepts_historical_events_but_rejects_other_modes():
    config = NotificationConfig(notification_mode="replay")
    event = make_event(source_mode="replay", event_time="2020-01-01T00:00:00+00:00")
    assert evaluate_policy(event, config).allowed
    assert not evaluate_policy(make_event(source_mode="live"), config).allowed
    assert not evaluate_policy(make_event(source_mode="demo"), config).allowed
