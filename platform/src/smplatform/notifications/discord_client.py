from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any

import httpx

log = logging.getLogger("notifications.discord_client")


@dataclass
class DiscordResponse:
    status_code: int
    message_id: str | None = None
    retry_after: float | None = None
    error_message: str | None = None
    is_uncertain: bool = False


class DiscordClient:
    def __init__(
        self,
        bot_token: str,
        timeout: float = 10.0,
        base_url: str = "https://discord.com/api/v10",
        client: httpx.Client | None = None,
    ) -> None:
        self.bot_token = bot_token
        self.timeout = timeout
        self.base_url = base_url.rstrip("/")
        self._client = client or httpx.Client(timeout=timeout)

    def _sanitize(self, text: str) -> str:
        """Never leak the bot token into logs or exceptions."""
        if not self.bot_token:
            return text
        return text.replace(self.bot_token, "***")

    def send_message(
        self, channel_id: str, payload: dict[str, Any]
    ) -> DiscordResponse:
        url = f"{self.base_url}/channels/{channel_id}/messages"
        headers = {
            "Authorization": f"Bot {self.bot_token}",
            "Content-Type": "application/json",
            "User-Agent": "CryptoSmartMoneyBot (https://github.com, v1.0)",
        }

        try:
            resp = self._client.post(url, json=payload, headers=headers)
        except httpx.TimeoutException as exc:
            msg = self._sanitize(f"Timeout khi gửi tới Discord: {exc}")
            log.warning(msg)
            # Timeout after request started is uncertain
            return DiscordResponse(
                status_code=408, error_message=msg, is_uncertain=True
            )
        except httpx.RequestError as exc:
            msg = self._sanitize(f"Lỗi kết nối tới Discord: {exc}")
            log.warning(msg)
            return DiscordResponse(
                status_code=503, error_message=msg, is_uncertain=False
            )

        if resp.status_code in (200, 201):
            try:
                data = resp.json()
                msg_id = str(data.get("id", ""))
                return DiscordResponse(status_code=resp.status_code, message_id=msg_id)
            except Exception as exc:
                return DiscordResponse(
                    status_code=resp.status_code,
                    message_id=None,
                    error_message=self._sanitize(str(exc)),
                )

        # Handle 429 Rate Limit
        if resp.status_code == 429:
            retry_after = 2.0
            try:
                body = resp.json()
                retry_after = float(body.get("retry_after", 2.0))
            except Exception:
                retry_header = resp.headers.get("Retry-After")
                if retry_header:
                    try:
                        retry_after = float(retry_header)
                    except ValueError:
                        pass
            log.warning("Bị Discord giới hạn tần suất (429), retry_after=%.2fs", retry_after)
            return DiscordResponse(
                status_code=429,
                retry_after=retry_after,
                error_message="Discord rate limit (429)",
            )

        # Other errors
        err_msg = self._sanitize(f"Discord API lỗi {resp.status_code}: {resp.text[:200]}")
        log.warning(err_msg)
        return DiscordResponse(
            status_code=resp.status_code,
            error_message=err_msg,
            is_uncertain=False,
        )

    def close(self) -> None:
        self._client.close()
