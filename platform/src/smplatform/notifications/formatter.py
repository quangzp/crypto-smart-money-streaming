from __future__ import annotations

import datetime as dt
import hashlib

from smplatform.core.alert_event import AlertEventV1
from smplatform.notifications.config import NotificationConfig

COLOR_CRITICAL = 0xE74C3C  # Red
COLOR_HIGH = 0xE67E22  # Orange/Gold


def make_nonce(delivery_key: str) -> str:
    """Generate a deterministic 24-character hex nonce for Discord enforce_nonce."""
    return hashlib.sha256(delivery_key.encode("utf-8")).hexdigest()[:24]


def truncate_label(val: str | None, max_len: int = 64) -> str:
    if not val:
        return "Không rõ"
    v = str(val).strip()
    return v[:max_len] if len(v) <= max_len else v[: max_len - 3] + "..."


def format_discord_message(event: AlertEventV1, config: NotificationConfig) -> tuple[dict, str]:
    """Format an AlertEventV1 into a Discord webhook/REST API message payload with embed."""
    delivery_key = event.delivery_key(config.environment, config.discord_channel_id)
    nonce = make_nonce(delivery_key)

    color = COLOR_CRITICAL if event.severity == "CRITICAL" else COLOR_HIGH

    # Parse on-chain timestamp for Discord dynamic timestamp display
    try:
        event_dt = dt.datetime.fromisoformat(event.event_time.replace("Z", "+00:00"))
        ts_unix = int(event_dt.timestamp())
        time_display = f"<t:{ts_unix}:F> (<t:{ts_unix}:R>)"
    except Exception:
        time_display = event.event_time

    from_label = truncate_label(event.from_entity)
    to_label = truncate_label(event.to_entity)

    # Format numbers
    try:
        amount_float = float(event.amount)
        amount_str = f"{amount_float:,.4f}".rstrip("0").rstrip(".")
    except Exception:
        amount_str = event.amount

    try:
        usd_float = float(event.value_usd)
        usd_str = f"${usd_float:,.2f}"
    except Exception:
        usd_str = f"${event.value_usd}"

    # Safe address shortener
    from_short = (
        f"`{event.from_address[:6]}...{event.from_address[-4:]}`"
        if len(event.from_address) >= 10
        else f"`{event.from_address}`"
    )
    to_short = (
        f"`{event.to_address[:6]}...{event.to_address[-4:]}`"
        if len(event.to_address) >= 10
        else f"`{event.to_address}`"
    )

    fields = [
        {
            "name": "📤 Quỹ / Người gửi",
            "value": f"**{from_label}**\n{from_short}",
            "inline": True,
        },
        {
            "name": "📥 Sàn / Người nhận",
            "value": f"**{to_label}**\n{to_short}",
            "inline": True,
        },
        {
            "name": "💎 Tài sản",
            "value": f"**{amount_str} {event.token}**\nƯớc tính: **{usd_str}**",
            "inline": True,
        },
        {
            "name": "⚡ Mức độ",
            "value": f"`{event.severity}`",
            "inline": True,
        },
        {
            "name": "⏰ Thời gian on-chain",
            "value": time_display,
            "inline": True,
        },
    ]

    # Links
    links = [f"[Xem giao dịch trên Etherscan](https://etherscan.io/tx/{event.tx_hash})"]
    if config.dashboard_public_url:
        base_url = config.dashboard_public_url.rstrip("/")
        links.append(f"[Xem trên Dashboard]({base_url}/alerts/{event.alert_id})")

    fields.append(
        {
            "name": "🔗 Liên kết",
            "value": " • ".join(links),
            "inline": False,
        }
    )

    footer_text = (
        f"ID: {event.alert_id[:8]} • Chế độ: {event.source_mode.upper()} "
        f"• Dataset: {event.dataset_id}"
    )

    demo_desc = (
        "Phát hiện ví lớn chuyển tài sản lên sàn giao dịch.\n"
        "*(Lưu ý: Nạp tài sản lên sàn, không đồng nghĩa giao dịch đã được bán ngay)*"
    )
    whale_desc = (
        "Phát hiện quỹ chuyển tài sản lên sàn giao dịch.\n"
        "*(Lưu ý: Quỹ nạp tài sản lên sàn, không đồng nghĩa giao dịch đã được bán ngay)*"
    )
    description = demo_desc if event.rule_version.endswith("any_to_exchange") else whale_desc

    embed = {
        "title": "🚨 Cảnh báo Cá voi nạp sàn (Whale-to-Exchange)",
        "description": description,
        "color": color,
        "fields": fields,
        "footer": {"text": footer_text},
        "timestamp": dt.datetime.now(dt.UTC).isoformat(),
    }

    payload = {
        "embeds": [embed],
        "allowed_mentions": {"parse": []},
        "nonce": nonce,
        "enforce_nonce": True,
    }

    return payload, nonce
