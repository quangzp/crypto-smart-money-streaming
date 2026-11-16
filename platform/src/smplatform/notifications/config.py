from __future__ import annotations

import os
from typing import Literal

from pydantic import BaseModel, Field


def _env(name: str, default: str = "") -> str:
    return os.environ.get(name, default)


def _env_bool(name: str, default: str) -> bool:
    return _env(name, default).lower() in ("true", "1", "yes")


def _env_list(name: str, default: str = "", upper: bool = False) -> list[str]:
    items = [s.strip() for s in _env(name, default).split(",") if s.strip()]
    return [s.upper() for s in items] if upper else items


class NotificationConfig(BaseModel):
    # Discord credentials & target
    discord_enabled: bool = Field(default_factory=lambda: _env_bool("DISCORD_ENABLED", "false"))
    discord_bot_token: str = Field(default_factory=lambda: _env("DISCORD_BOT_TOKEN"))
    discord_channel_id: str = Field(default_factory=lambda: _env("DISCORD_CHANNEL_ID"))
    discord_guild_id: str = Field(default_factory=lambda: _env("DISCORD_GUILD_ID"))

    # Filters
    discord_min_usd: float = Field(
        default_factory=lambda: float(_env("DISCORD_MIN_USD", "1000000.0"))
    )
    discord_severities: list[str] = Field(
        default_factory=lambda: _env_list("DISCORD_SEVERITIES", "HIGH,CRITICAL", upper=True)
    )
    discord_tokens: list[str] = Field(
        default_factory=lambda: _env_list("DISCORD_TOKENS", upper=True)
    )
    discord_entities: list[str] = Field(default_factory=lambda: _env_list("DISCORD_ENTITIES"))

    # Operational mode & freshness
    notification_mode: Literal["live", "replay", "demo"] = Field(
        default_factory=lambda: _env("NOTIFICATION_MODE", "live").lower()  # type: ignore
    )
    notification_dataset_id: str = Field(
        default_factory=lambda: _env("NOTIFICATION_DATASET_ID", "ethereum-mainnet")
    )
    notification_ledger_path: str = Field(
        default_factory=lambda: _env("NOTIFICATION_LEDGER_PATH", "delivery_ledger.sqlite3")
    )
    notification_dry_run: bool = Field(
        default_factory=lambda: _env_bool("NOTIFICATION_DRY_RUN", "true")
    )
    discord_max_messages_per_minute: int = Field(
        default_factory=lambda: int(_env("DISCORD_MAX_MESSAGES_PER_MINUTE", "10"))
    )
    max_event_age_seconds: int = Field(
        default_factory=lambda: int(_env("MAX_EVENT_AGE_SECONDS", "900"))
    )
    dashboard_public_url: str = Field(default_factory=lambda: _env("DASHBOARD_PUBLIC_URL"))

    # Kafka
    kafka_bootstrap: str = Field(default_factory=lambda: _env("KAFKA_BOOTSTRAP", "localhost:9092"))
    kafka_alert_topic: str = Field(default_factory=lambda: _env("KAFKA_ALERT_TOPIC", "alerts.v1"))
    kafka_alert_dlq_topic: str = Field(
        default_factory=lambda: _env("KAFKA_ALERT_DLQ_TOPIC", "alerts.discord.dlq.v1")
    )
    kafka_alert_consumer_group: str = Field(
        default_factory=lambda: _env("KAFKA_ALERT_CONSUMER_GROUP", "discord-notifier-v1")
    )

    # General
    environment: str = Field(default_factory=lambda: _env("ENVIRONMENT", "dev"))
    prometheus_port: int = Field(default_factory=lambda: int(_env("PROMETHEUS_PORT", "9109")))

    def masked_token(self) -> str:
        if not self.discord_bot_token:
            return "<none>"
        if len(self.discord_bot_token) <= 8:
            return "***"
        return f"{self.discord_bot_token[:4]}...{self.discord_bot_token[-4:]}"

    def validate_for_sending(self) -> list[str]:
        """Check prerequisites for actively dispatching to Discord."""
        errors = []
        if self.discord_enabled and not self.notification_dry_run:
            if not self.discord_bot_token:
                errors.append("DISCORD_BOT_TOKEN không được để trống khi gửi thật")
            if not self.discord_channel_id:
                errors.append("DISCORD_CHANNEL_ID không được để trống khi gửi thật")
        if self.discord_min_usd < 0:
            errors.append("DISCORD_MIN_USD không được âm")
        if self.discord_max_messages_per_minute <= 0:
            errors.append("DISCORD_MAX_MESSAGES_PER_MINUTE phải lớn hơn 0")
        return errors
