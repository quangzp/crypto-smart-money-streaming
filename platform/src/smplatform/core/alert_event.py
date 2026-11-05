from __future__ import annotations

import datetime as dt
import hashlib
from decimal import Decimal
from typing import Any, Literal

from pydantic import BaseModel, Field, field_validator, model_validator


def compute_alert_id(chain_id: int, tx_hash: str, log_index: int, alert_type: str) -> str:
    """Generate SHA-256 hash for deterministic deduplication across pipeline."""
    norm = f"{chain_id}:{tx_hash.lower()}:{log_index}:{alert_type}"
    return hashlib.sha256(norm.encode("utf-8")).hexdigest()


def compute_delivery_key(environment: str, channel_id: str, alert_id: str) -> str:
    """Unique delivery key per environment and target channel."""
    return f"{environment}:{channel_id}:{alert_id}"


class AlertEventV1(BaseModel):
    schema_version: int = 1
    alert_id: str = ""
    alert_type: str = "whale_to_exchange"
    rule_version: str = "v1"
    chain_id: int = 1
    tx_hash: str
    log_index: int
    event_time: str
    detected_at: str
    from_address: str
    from_entity: str | None = None
    to_address: str
    to_entity: str | None = None
    token: str
    amount: str
    value_usd: str
    severity: Literal["HIGH", "CRITICAL"]
    source_mode: Literal["live", "replay", "demo"] = "live"
    dataset_id: str = "ethereum-mainnet"
    source_commit_version: int | None = None

    @field_validator("tx_hash")
    @classmethod
    def validate_tx_hash(cls, v: str) -> str:
        v = v.strip().lower()
        if not v.startswith("0x") or len(v) != 66:
            raise ValueError(f"tx_hash không hợp lệ: {v}")
        return v

    @field_validator("amount", "value_usd")
    @classmethod
    def validate_non_negative_number(cls, v: str) -> str:
        try:
            d = Decimal(str(v))
        except Exception as exc:
            raise ValueError(f"Giá trị không phải số thập phân hợp lệ: {v}") from exc
        if not d.is_finite() or d < 0:
            raise ValueError(f"Số lượng/giá trị phải là số hữu hạn không âm: {v}")
        return str(v)

    @field_validator("event_time", "detected_at")
    @classmethod
    def validate_iso_timestamp(cls, v: str) -> str:
        try:
            # Check ISO format parsing
            dt.datetime.fromisoformat(v.replace("Z", "+00:00"))
        except Exception as exc:
            raise ValueError(f"Thời gian không đúng chuẩn ISO-8601: {v}") from exc
        return v

    @model_validator(mode="before")
    @classmethod
    def ensure_alert_id(cls, values: Any) -> Any:
        if isinstance(values, dict):
            alert_id = values.get("alert_id")
            if not alert_id:
                chain_id = values.get("chain_id", 1)
                tx_hash = values.get("tx_hash", "")
                log_index = values.get("log_index", 0)
                alert_type = values.get("alert_type", "whale_to_exchange")
                values["alert_id"] = compute_alert_id(chain_id, tx_hash, log_index, alert_type)
        return values

    def delivery_key(self, environment: str, channel_id: str) -> str:
        return compute_delivery_key(environment, channel_id, self.alert_id)
