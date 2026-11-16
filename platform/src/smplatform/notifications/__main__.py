from __future__ import annotations

import argparse
import datetime as dt
import json
import logging
import sys

# Ensure UTF-8 output on Windows consoles
if hasattr(sys.stdout, "reconfigure"):
    try:
        sys.stdout.reconfigure(encoding="utf-8")
        sys.stderr.reconfigure(encoding="utf-8")
    except Exception:
        pass

from smplatform.core.alert_event import AlertEventV1
from smplatform.notifications.config import NotificationConfig
from smplatform.notifications.discord_client import DiscordClient
from smplatform.notifications.formatter import format_discord_message
from smplatform.notifications.metrics import start_metrics_server
from smplatform.notifications.worker import NotificationWorker

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
log = logging.getLogger("notifications.cli")


def cmd_validate_config(config: NotificationConfig) -> int:
    print("=== KIỂM TRA CẤU HÌNH DISCORD NOTIFIER ===")
    print(f"Environment:                {config.environment}")
    print(f"Notification Mode:          {config.notification_mode}")
    print(f"Dry Run:                    {config.notification_dry_run}")
    print(f"Discord Enabled:            {config.discord_enabled}")
    print(f"Discord Bot Token:          {config.masked_token()}")
    print(f"Discord Channel ID:         {config.discord_channel_id or '<none>'}")
    print(f"Discord Guild ID:           {config.discord_guild_id or '<none>'}")
    print(f"Min USD:                    ${config.discord_min_usd:,.2f}")
    print(f"Severities:                 {config.discord_severities}")
    print(f"Allowed Tokens:             {config.discord_tokens or '<tất cả>'}")
    print(f"Allowed Entities:           {config.discord_entities or '<tất cả>'}")
    print(f"Max Rate / Minute:          {config.discord_max_messages_per_minute}")
    print(f"Max Event Age (Seconds):    {config.max_event_age_seconds}")
    print(f"Ledger Path:                {config.notification_ledger_path}")
    print(f"Kafka Bootstrap:            {config.kafka_bootstrap}")
    print(f"Kafka Alert Topic:          {config.kafka_alert_topic}")
    print(f"Kafka DLQ Topic:            {config.kafka_alert_dlq_topic}")

    errors = config.validate_for_sending()
    if errors:
        print("\n[CẢNH BÁO / LỖI CẤU HÌNH]:")
        for err in errors:
            print(f"  - {err}")
        return 1
    print("\n=> Cấu hình hợp lệ.")
    return 0


def cmd_preview(config: NotificationConfig, severity: str, usd: float, token: str) -> int:
    event = AlertEventV1(
        tx_hash="0x" + "a" * 64,
        log_index=0,
        event_time=dt.datetime.now(dt.UTC).isoformat(),
        detected_at=dt.datetime.now(dt.UTC).isoformat(),
        from_address="0x" + "1" * 40,
        from_entity="Wintermute",
        to_address="0x" + "2" * 40,
        to_entity="Binance",
        token=token,
        amount=str(usd / 3000.0),
        value_usd=str(usd),
        severity=severity,  # type: ignore
        source_mode=config.notification_mode,
        dataset_id=config.notification_dataset_id,
    )
    payload, nonce = format_discord_message(event, config)
    print("=== PREVIEW DISCORD MESSAGE PAYLOAD ===")
    print(f"Nonce: {nonce}")
    print(json.dumps(payload, indent=2, ensure_ascii=False))
    return 0


def cmd_send_test(config: NotificationConfig, severity: str, usd: float) -> int:
    if not config.discord_bot_token or not config.discord_channel_id:
        print("Lỗi: Cần cung cấp DISCORD_BOT_TOKEN và DISCORD_CHANNEL_ID để gửi test.")
        return 1

    client = DiscordClient(bot_token=config.discord_bot_token)
    event = AlertEventV1(
        tx_hash="0x" + "b" * 64,
        log_index=0,
        event_time=dt.datetime.now(dt.UTC).isoformat(),
        detected_at=dt.datetime.now(dt.UTC).isoformat(),
        from_address="0x" + "3" * 40,
        from_entity="Wintermute (Test Demo)",
        to_address="0x" + "4" * 40,
        to_entity="Binance (Test Demo)",
        token="ETH",
        amount=str(usd / 3000.0),
        value_usd=str(usd),
        severity=severity,  # type: ignore
        source_mode="demo",
        dataset_id="demo-test",
    )
    payload, nonce = format_discord_message(event, config)
    print(f"Đang gửi thông báo kiểm thử tới Discord channel {config.discord_channel_id}...")
    resp = client.send_message(config.discord_channel_id, payload)
    if resp.status_code in (200, 201):
        print(f"Thành công! Discord message ID: {resp.message_id}")
        return 0
    print(f"Thất bại (HTTP {resp.status_code}): {resp.error_message}")
    return 1


def cmd_run(config: NotificationConfig) -> int:
    errors = config.validate_for_sending()
    if not config.notification_dry_run and not config.discord_enabled:
        errors.append("Gửi thật cần DISCORD_ENABLED=true")
    if errors:
        for error in errors:
            log.error("Cấu hình không hợp lệ: %s", error)
        return 1
    if config.prometheus_port > 0:
        start_metrics_server(config.prometheus_port)
    worker = NotificationWorker(config)
    try:
        worker.run()
    except KeyboardInterrupt:
        log.info("Nhận tín hiệu dừng (Ctrl+C)...")
    finally:
        worker.stop()
    return 0


def main() -> None:
    parser = argparse.ArgumentParser(description="Crypto Smart Money Discord Notifier")
    subparsers = parser.add_subparsers(dest="command", required=True)

    # run
    subparsers.add_parser("run", help="Chạy tiến trình notifier worker")

    # validate-config
    subparsers.add_parser("validate-config", help="Kiểm tra tính hợp lệ của cấu hình")

    # preview
    preview_parser = subparsers.add_parser("preview", help="Xem trước nội dung embed")
    preview_parser.add_argument("--severity", choices=["HIGH", "CRITICAL"], default="HIGH")
    preview_parser.add_argument("--usd", type=float, default=2500000.0)
    preview_parser.add_argument("--token", default="ETH")

    # send-test
    test_parser = subparsers.add_parser("send-test", help="Gửi một alert test lên Discord channel")
    test_parser.add_argument("--severity", choices=["HIGH", "CRITICAL"], default="HIGH")
    test_parser.add_argument("--usd", type=float, default=2500000.0)

    args = parser.parse_args()
    config = NotificationConfig()

    if args.command == "validate-config":
        sys.exit(cmd_validate_config(config))
    elif args.command == "preview":
        sys.exit(cmd_preview(config, args.severity, args.usd, args.token))
    elif args.command == "send-test":
        sys.exit(cmd_send_test(config, args.severity, args.usd))
    elif args.command == "run":
        sys.exit(cmd_run(config))


if __name__ == "__main__":
    main()
