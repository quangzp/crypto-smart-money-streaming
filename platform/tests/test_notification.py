import json

import httpx
import pytest

from smplatform.notification.telegram import (
    Notifier,
    SeenStore,
    TelegramClient,
    TelegramConfig,
    format_alert,
    should_send,
)

ALERT = {
    "day": "2026-09-10",
    "ts": "2026-09-10T08:23:01.000Z",
    "tx_hash": "0x" + "ab" * 32,
    "log_index": 0,
    "token": "ETH",
    "from_address": "0x84d34f4f83a87596cd3fb6887cff8f17bf5a7b83",
    "from_entity": "Alameda <Research>",
    "to_address": "0x3d55ccb2a943d88d39dd2e62daf767c69fd0179f",
    "to_entity": "OKX",
    "amount": 4963.756671,
    "value_usd": 12303564.38,
    "severity": "CRITICAL",
}


def cfg(**kw) -> TelegramConfig:
    return TelegramConfig(**{"token": "T", "chat_ids": ("-100", "42"), **kw})


class FakeTelegram:
    def __init__(self, responses: list[httpx.Response] | None = None) -> None:
        self.sent: list[dict] = []
        self.responses = responses or []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.sent.append(json.loads(request.content))
        if self.responses:
            return self.responses.pop(0)
        return httpx.Response(200, json={"ok": True, "result": {}})


def client(fake: FakeTelegram) -> TelegramClient:
    return TelegramClient("T", http=httpx.Client(transport=httpx.MockTransport(fake)))


def test_format_escapes_html_and_compacts_usd():
    text = format_alert(ALERT, cfg())
    assert "🔴 <b>CRITICAL" in text
    assert "Alameda &lt;Research&gt;" in text
    assert "4,963.76 ETH" in text and "$12.30M" in text
    assert "2026-09-10 08:23 UTC" in text
    assert "/wallet/" not in text


def test_format_adds_dashboard_links_and_accepts_epoch_ts():
    text = format_alert({**ALERT, "ts": 1789023057}, cfg(dashboard_url="https://sm.example"))
    assert 'href="https://sm.example/wallet/0x84d3' in text
    assert "2026-09-10" in text


def test_format_accepts_alert_event_v1_from_relay():
    from smplatform.core.alert_event import AlertEventV1
    from smplatform.processing.streaming.alert_relay import row_to_event_dict

    row = {k: v for k, v in ALERT.items() if k not in ("day", "ts")}
    event = row_to_event_dict({**row, "ts": "2026-09-10T08:23:01+00:00"})
    AlertEventV1.model_validate(event)
    text = format_alert(event, cfg())
    assert "4,963.76 ETH" in text and "$12.30M" in text
    assert "2026-09-10 08:23 UTC" in text


def test_severity_filter():
    assert should_send(ALERT, "HIGH")
    assert not should_send({**ALERT, "severity": "HIGH"}, "CRITICAL")
    assert not should_send({**ALERT, "severity": "LOW"}, "HIGH")


def test_notifier_sends_to_every_chat_once():
    fake = FakeTelegram()
    n = Notifier(cfg(), client(fake), SeenStore())
    assert n.handle(ALERT)
    assert not n.handle(ALERT)
    assert [m["chat_id"] for m in fake.sent] == ["-100", "42"]
    assert fake.sent[0]["parse_mode"] == "HTML"


def test_client_waits_on_rate_limit(monkeypatch):
    monkeypatch.setattr("smplatform.notification.telegram.time.sleep", lambda s: None)
    fake = FakeTelegram([httpx.Response(429, json={"ok": False, "parameters": {"retry_after": 1}})])
    client(fake).send("42", "hi")
    assert len(fake.sent) == 2


def test_client_raises_on_rejection():
    fake = FakeTelegram([httpx.Response(400, json={"ok": False, "description": "chat not found"})])
    with pytest.raises(RuntimeError, match="chat not found"):
        client(fake).send("42", "hi")


def test_failed_send_is_not_marked_seen():
    fake = FakeTelegram([httpx.Response(403, json={"ok": False, "description": "blocked"})])
    n = Notifier(cfg(chat_ids=("42",)), client(fake), SeenStore())
    with pytest.raises(RuntimeError):
        n.handle(ALERT)
    assert n.handle(ALERT)


def test_format_unlabelled_sender():
    text = format_alert({**ALERT, "from_entity": ""}, cfg())
    assert "<b>Ví chưa gắn nhãn</b> → <b>OKX</b>" in text
