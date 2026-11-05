from __future__ import annotations

import os
from typing import Literal
from pydantic import BaseModel, Field


class NotificationConfig(BaseModel):
    # Discord credentials & target
    discord_enabled: bool = Field(default_factory=lambda: os.environ.get("DISCORD_ENABLED", "false").lower() in ("true", "1", "yes"))
    discord_bot_token: str = Field(default_factory=lambda: os.environ.get("DISCORD_BOT_TOKEN", ""))
    discord_channel_id: str = Field(default_factory=lambda: os.environ.get("DISCORD_CHANNEL_ID", ""))
    discord_guild_id: str = Field(default_factory=lambda: os.environ.get("DISCORD_GUILD_ID", ""))

    # Filters
    discord_min_usd: float = Field(default_factory=lambda: float(os.environ.get("DISCORD_MIN_USD", "1000000.0")))
    discord_severities: list[str] = Field(
        default_factory=lambda: [s.strip().upper() for s in os.environ.get("DISCORD_SEVERITIES", "HIGH,CRITICAL").split(",") if s.strip()]
    )
    discord_tokens: list[str] = Field(
        default_factory=lambda: [t.strip().upper() for t in os.environ.get("DISCORD_TOKENS", "").split(",") if t.strip()]
    )
    discord_entities: list[str] = Field(
        default_factory=lambda: [e.strip() for e in os.environ.get("DISCORD_ENTITIES", "").split(",") if e.strip()]
    )

    # Operational mode & freshness
    notification_mode: Literal["live", "replay", "demo"] = Field(
        default_factory=lambda: os.environ.get("NOTIFICATION_MODE", "live").lower()  # type: ignore
    )
    notification_dataset_id: str = Field(default_factory=lambda: os.environ.get("NOTIFICATION_DATASET_ID", "ethereum-mainnet"))
    notification_ledger_path: str = Field(
        default_factory=lambda: os.environ.get("NOTIFICATION_LEDGER_PATH", "delivery_ledger.sqlite3")
    )
    notification_dry_run: bool = Field(
        default_factory=lambda: os.environ.get("NOTIFICATION_DRY_RUN", "true").lower() in ("true", "1", "yes")
    )
    discord_max_messages_per_minute: int = Field(
        default_factory=lambda: int(os.environ.get("DISCORD_MAX_MESSAGES_PER_MINUTE", "10"))
    )
    max_event_age_seconds: int = Field(
        default_factory=lambda: int(os.environ.get("MAX_EVENT_AGE_SECONDS", "900"))
    )
    dashboard_public_url: str = Field(default_factory=lambda: os.environ.get("DASHBOARD_PUBLIC_URL", ""))

    # Kafka
    kafka_bootstrap: str = Field(default_factory=lambda: os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"))
    kafka_alert_topic: str = Field(default_factory=lambda: os.environ.get("KAFKA_ALERT_TOPIC", "alerts.v1"))
    kafka_alert_dlq_topic: str = Field(
        default_factory=lambda: os.environ.get("KAFKA_ALERT_DLQ_TOPIC", "alerts.discord.dlq.v1")
    )
    kafka_alert_consumer_group: str = Field(
        default_factory=lambda: os.environ.get("KAFKA_ALERT_CONSUMER_GROUP", "discord-notifier-v1")
    )

    # General
    environment: str = Field(default_factory=lambda: os.environ.get("ENVIRONMENT", "dev"))
    prometheus_port: int = Field(default_factory=lambda: int(os.environ.get("PROMETHEUS_PORT", "9109")))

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
