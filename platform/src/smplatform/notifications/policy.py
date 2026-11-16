from __future__ import annotations

import datetime as dt
from dataclasses import dataclass

from smplatform.core.alert_event import AlertEventV1
from smplatform.notifications.config import NotificationConfig


@dataclass(frozen=True)
class PolicyResult:
    allowed: bool
    reason: str = "ok"


def evaluate_policy(
    event: AlertEventV1,
    config: NotificationConfig,
    now: dt.datetime | None = None,
) -> PolicyResult:
    """Evaluate whether an AlertEventV1 passes notification policy filters."""
    # 1. Mode isolation
    if event.source_mode != config.notification_mode:
        return PolicyResult(
            False,
            f"mismatch_source_mode: config is {config.notification_mode} "
            f"but event is {event.source_mode}",
        )

    # 2. USD threshold
    val_usd = float(event.value_usd)
    if val_usd < config.discord_min_usd:
        return PolicyResult(
            False, f"below_min_usd: {val_usd:.2f} < {config.discord_min_usd:.2f}"
        )

    # 3. Severity
    if event.severity not in config.discord_severities:
        return PolicyResult(
            False, f"severity_not_allowed: {event.severity} not in {config.discord_severities}"
        )

    # 4. Token filter
    if config.discord_tokens:
        allowed_tokens = {t.upper() for t in config.discord_tokens}
        if event.token.upper() not in allowed_tokens:
            return PolicyResult(
                False, f"token_not_allowed: {event.token} not in {allowed_tokens}"
            )

    # 5. Entity filter
    if config.discord_entities:
        allowed_entities = {e.lower() for e in config.discord_entities}
        from_match = (event.from_entity or "").lower() in allowed_entities
        to_match = (event.to_entity or "").lower() in allowed_entities
        if not (from_match or to_match):
            return PolicyResult(
                False,
                f"entity_not_allowed: from='{event.from_entity}', to='{event.to_entity}'",
            )

    # 6. Freshness for live events
    if config.notification_mode == "live" and config.max_event_age_seconds > 0:
        if now is None:
            now = dt.datetime.now(dt.UTC)
        try:
            event_dt = dt.datetime.fromisoformat(event.event_time.replace("Z", "+00:00"))
            age = (now - event_dt).total_seconds()
            if age > config.max_event_age_seconds:
                return PolicyResult(
                    False, f"stale: age={age:.1f}s > {config.max_event_age_seconds}s"
                )
        except Exception:
            pass

    return PolicyResult(True, "ok")
