"""Envelope Etherscan V2: status=0 chỉ là "hết dữ liệu" với thông điệp No transactions found."""

from __future__ import annotations

import httpx
import pytest
from tenacity import stop_after_attempt, wait_none

from simulator.backfill.etherscan import EtherscanClient, EtherscanError


def _client(payload: dict, seen: list) -> EtherscanClient:
    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json=payload)

    client = EtherscanClient(api_key="test-key", pace_per_sec=1000)
    client._client = httpx.Client(transport=httpx.MockTransport(handler))
    return client


def _get_once(client: EtherscanClient, params: dict) -> dict:
    return EtherscanClient._get.retry_with(
        stop=stop_after_attempt(1), wait=wait_none(), reraise=True
    )(client, params)


def test_v2_endpoint_with_chainid():
    seen: list = []
    client = _client({"status": "1", "message": "OK", "result": []}, seen)
    _get_once(client, {"module": "account", "action": "txlist"})
    assert seen[0].url.path == "/v2/api" and seen[0].url.params["chainid"] == "1"


def test_no_data_is_not_an_error():
    client = _client({"status": "0", "message": "No transactions found", "result": []}, [])
    assert _get_once(client, {"module": "account"})["result"] == []


@pytest.mark.parametrize(
    "result",
    [
        "Max calls per sec rate limit reached (3/sec)",
        "Invalid API Key",
        "You are using a deprecated V1 endpoint",
    ],
)
def test_rate_limit_and_errors_raise_for_retry(result):
    client = _client({"status": "0", "message": "NOTOK", "result": result}, [])
    with pytest.raises(EtherscanError):
        _get_once(client, {"module": "account"})
