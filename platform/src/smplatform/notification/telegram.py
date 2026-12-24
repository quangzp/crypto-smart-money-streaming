from __future__ import annotations

import html
import json
import logging
import os
import sys
import time
from dataclasses import dataclass
from datetime import UTC, datetime

import httpx

log = logging.getLogger("telegram-notifier")
TOPIC = os.environ.get("ALERTS_TOPIC", "alerts.v1")
SEVERITY_RANK = {"HIGH": 1, "CRITICAL": 2}
ICON = {"HIGH": "🟠", "CRITICAL": "🔴"}
SEEN_TTL_S = 7 * 86400


@dataclass(frozen=True)
class TelegramConfig:
    token: str
    chat_ids: tuple[str, ...]
    min_severity: str = "HIGH"
    dashboard_url: str = ""
    explorer_url: str = "https://etherscan.io"

    @classmethod
    def from_env(cls) -> TelegramConfig:
        token = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
        raw_chats = os.environ.get("TELEGRAM_CHAT_ID", "").split(",")
        chats = tuple(c.strip() for c in raw_chats if c.strip())
        if not token or not chats:
            raise SystemExit("thiếu TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID (điền vào .env gốc repo)")
        severity = os.environ.get("TELEGRAM_MIN_SEVERITY", "HIGH").strip().upper()
        if severity not in SEVERITY_RANK:
            raise SystemExit(f"TELEGRAM_MIN_SEVERITY phải là {' | '.join(SEVERITY_RANK)}")
        return cls(
            token=token,
            chat_ids=chats,
            min_severity=severity,
            dashboard_url=os.environ.get("DASHBOARD_URL", "").rstrip("/"),
        )


def should_send(alert: dict, min_severity: str) -> bool:
    return SEVERITY_RANK.get(alert.get("severity", ""), 0) >= SEVERITY_RANK[min_severity]


def alert_key(alert: dict) -> str:
    return f"{alert['tx_hash']}:{alert.get('log_index', 0)}"


def _usd(v: float) -> str:
    for unit, div in (("B", 1e9), ("M", 1e6), ("K", 1e3)):
        if abs(v) >= div:
            return f"${v / div:,.2f}{unit}"
    return f"${v:,.0f}"


def _time(ts) -> str:
    if isinstance(ts, int | float):
        dt = datetime.fromtimestamp(ts, UTC)
    else:
        dt = datetime.fromisoformat(str(ts).replace("Z", "+00:00"))
        dt = dt if dt.tzinfo else dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC).strftime("%Y-%m-%d %H:%M UTC")


def format_alert(alert: dict, cfg: TelegramConfig) -> str:
    e = html.escape
    severity = alert.get("severity", "")
    source = e(alert.get("from_entity") or "Ví chưa gắn nhãn")
    target = e(alert.get("to_entity") or "?")
    amount = f"{float(alert['amount']):,.2f} {e(alert.get('token', ''))}"
    value = _usd(float(alert["value_usd"]))
    wallet = e(alert["from_address"])
    links = [f'<a href="{cfg.explorer_url}/tx/{e(alert["tx_hash"])}">Giao dịch</a>']
    if cfg.dashboard_url:
        links.append(f'<a href="{cfg.dashboard_url}/wallet/{wallet}">Ví nguồn</a>')
        links.append(f'<a href="{cfg.dashboard_url}/alerts">Dashboard</a>')
    return "\n".join(
        [
            f"{ICON.get(severity, '⚠️')} <b>{e(severity)} · Whale-to-Exchange</b>",
            f"<b>{source}</b> → <b>{target}</b>",
            f"{amount} · <b>{value}</b>",
            f"<code>{wallet}</code>",
            f"🕒 {_time(alert.get('event_time') or alert['ts'])}",
            " · ".join(links),
        ]
    )


class TelegramClient:
    def __init__(self, token: str, http: httpx.Client | None = None, max_retries: int = 5) -> None:
        self._url = f"https://api.telegram.org/bot{token}"
        self._http = http or httpx.Client(timeout=10)
        self._max_retries = max_retries

    def send(self, chat_id: str, text: str) -> None:
        payload = {
            "chat_id": chat_id,
            "text": text,
            "parse_mode": "HTML",
            "disable_web_page_preview": True,
        }
        for attempt in range(self._max_retries):
            try:
                r = self._http.post(f"{self._url}/sendMessage", json=payload)
            except httpx.TransportError as exc:
                log.warning("Telegram không kết nối được (%s), thử lại", type(exc).__name__)
                time.sleep(2**attempt)
                continue
            if r.status_code == 429:
                time.sleep(float(r.json().get("parameters", {}).get("retry_after", 1)))
                continue
            if r.status_code >= 500:
                time.sleep(2**attempt)
                continue
            body = r.json()
            if not body.get("ok"):
                raise RuntimeError(f"Telegram từ chối ({r.status_code}): {body.get('description')}")
            return
        raise RuntimeError(f"Telegram không nhận tin sau {self._max_retries} lần thử")


class SeenStore:
    def __init__(self, redis=None) -> None:
        self._redis = redis
        self._local: set[str] = set()

    def is_new(self, key: str) -> bool:
        return key not in self._local and not (
            self._redis is not None and self._redis.exists(f"telegram:sent:{key}")
        )

    def mark(self, key: str) -> None:
        self._local.add(key)
        if self._redis is not None:
            self._redis.set(f"telegram:sent:{key}", 1, ex=SEEN_TTL_S)


class Notifier:
    def __init__(self, cfg: TelegramConfig, client: TelegramClient, seen: SeenStore) -> None:
        self.cfg, self.client, self.seen = cfg, client, seen

    def handle(self, alert: dict) -> bool:
        key = alert_key(alert)
        if not should_send(alert, self.cfg.min_severity) or not self.seen.is_new(key):
            return False
        text = format_alert(alert, self.cfg)
        for chat in self.cfg.chat_ids:
            self.client.send(chat, text)
        self.seen.mark(key)
        log.info(
            "đã gửi %s %s → %s %s",
            alert.get("severity"),
            alert.get("from_entity"),
            alert.get("to_entity"),
            _usd(float(alert["value_usd"])),
        )
        return True


def consume(consumer, notifier: Notifier) -> None:
    consumer.subscribe([TOPIC])
    log.info(
        "đang nghe %s → %d chat, mức tối thiểu %s",
        TOPIC,
        len(notifier.cfg.chat_ids),
        notifier.cfg.min_severity,
    )
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            log.warning("Kafka: %s", msg.error())
            continue
        try:
            alert = json.loads(msg.value())
        except ValueError:
            log.error("bỏ qua bản ghi không phải JSON tại offset %d", msg.offset())
            consumer.commit(message=msg, asynchronous=False)
            continue
        while True:
            try:
                notifier.handle(alert)
                break
            except RuntimeError as exc:
                log.error("%s — thử lại sau 30 giây", exc)
                time.sleep(30)
        consumer.commit(message=msg, asynchronous=False)


def send_test(cfg: TelegramConfig, client: TelegramClient) -> None:
    sample = {
        "tx_hash": "0x" + "0" * 64,
        "log_index": 0,
        "ts": int(time.time()),
        "token": "ETH",
        "from_address": "0x" + "0" * 40,
        "from_entity": "TEST Fund",
        "to_entity": "Binance",
        "amount": 5000,
        "value_usd": 12_500_000,
        "severity": "CRITICAL",
    }
    text = "✅ <b>Kết nối thành công</b> — đây là tin thử:\n\n" + format_alert(sample, cfg)
    for chat in cfg.chat_ids:
        client.send(chat, text)
    log.info("đã gửi tin thử tới %d chat", len(cfg.chat_ids))


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    cfg = TelegramConfig.from_env()
    client = TelegramClient(cfg.token)
    if "--test" in sys.argv[1:]:
        send_test(cfg, client)
        return
    from confluent_kafka import Consumer

    from smplatform.infra import redis as redis_infra

    consumer = Consumer(
        {
            "bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"),
            "group.id": os.environ.get("TELEGRAM_GROUP_ID", "telegram-notifier"),
            "enable.auto.commit": False,
            "auto.offset.reset": os.environ.get("TELEGRAM_START_FROM", "latest"),
        }
    )
    redis = redis_infra.connect() if redis_infra.configured() else None
    try:
        consume(consumer, Notifier(cfg, client, SeenStore(redis)))
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
