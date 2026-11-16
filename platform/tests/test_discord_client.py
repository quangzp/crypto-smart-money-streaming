import httpx

from smplatform.notifications.discord_client import DiscordClient


def test_discord_client_success():
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.headers["Authorization"] == "Bot secret_token_xyz"
        return httpx.Response(200, json={"id": "msg_998877"})

    transport = httpx.MockTransport(handler)
    client = httpx.Client(transport=transport)
    discord = DiscordClient(bot_token="secret_token_xyz", client=client)

    resp = discord.send_message("12345", {"content": "hello"})
    assert resp.status_code == 200
    assert resp.message_id == "msg_998877"
    assert resp.is_uncertain is False


def test_discord_client_rate_limited():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            429,
            json={"retry_after": 3.5, "message": "You are being rate limited."},
            headers={"Retry-After": "3.5"},
        )

    transport = httpx.MockTransport(handler)
    client = httpx.Client(transport=transport)
    discord = DiscordClient(bot_token="secret_token_xyz", client=client)

    resp = discord.send_message("12345", {"content": "hello"})
    assert resp.status_code == 429
    assert resp.retry_after == 3.5


def test_discord_client_401_sanitized():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(401, text="secret_token_xyz is invalid token")

    transport = httpx.MockTransport(handler)
    client = httpx.Client(transport=transport)
    discord = DiscordClient(bot_token="secret_token_xyz", client=client)

    resp = discord.send_message("12345", {"content": "hello"})
    assert resp.status_code == 401
    assert "secret_token_xyz" not in resp.error_message
    assert "***" in resp.error_message


def test_discord_client_timeout_is_uncertain():
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("Read timed out")

    transport = httpx.MockTransport(handler)
    client = httpx.Client(transport=transport)
    discord = DiscordClient(bot_token="secret_token_xyz", client=client)

    resp = discord.send_message("12345", {"content": "hello"})
    assert resp.status_code == 408
    assert resp.is_uncertain is True
