"""Etherscan REST client + transform về format canonical của simulator.

Đây là thành phần DUY NHẤT của cả project chạm wire format Etherscan thật.
Mọi thành phần khác chỉ làm việc với Data API v1 (mock server) hoặc Transfer nội bộ Bài 2.
"""

from __future__ import annotations

import os
import time

import httpx
from tenacity import (
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
)

from simulator.db import TOKEN_WHITELIST

# API V1 (https://api.etherscan.io/api) đã ngừng: trả status=0 "deprecated V1 endpoint"
# → bắt buộc V2 + chainid
DEFAULT_BASE_URL = os.environ.get("ETHERSCAN_API_BASE", "https://api.etherscan.io/v2/api")
CHAIN_ID = 1  # Ethereum mainnet
# status=0 hợp lệ (không phải lỗi): ví không có giao dịch trong khoảng block đã hỏi
NO_DATA_MESSAGES = ("No transactions found", "No records found", "No token transfers found")


class EtherscanError(RuntimeError):
    """Envelope lỗi không mong muốn từ Etherscan."""


class TokenBucket:
    """Pace tối đa: rate request/giây (AC T2.1: ≤5 req/s)."""

    def __init__(self, rate_per_sec: float) -> None:
        self._min_interval = 1.0 / rate_per_sec
        self._last = 0.0

    def wait(self) -> None:
        now = time.monotonic()
        elapsed = now - self._last
        if elapsed < self._min_interval:
            time.sleep(self._min_interval - elapsed)
        self._last = time.monotonic()


class EtherscanClient:
    def __init__(
        self,
        api_key: str,
        base_url: str = DEFAULT_BASE_URL,
        pace_per_sec: float = 5.0,
        timeout: float = 30.0,
    ) -> None:
        self._api_key = api_key
        self._base_url = base_url
        self._bucket = TokenBucket(pace_per_sec)
        self._client = httpx.Client(timeout=timeout)

    @retry(
        retry=retry_if_exception_type((httpx.HTTPError, EtherscanError)),
        wait=wait_exponential(multiplier=1, min=1, max=30),
        stop=stop_after_attempt(6),
    )
    def _get(self, params: dict) -> dict:
        self._bucket.wait()
        response = self._client.get(
            self._base_url, params={"chainid": CHAIN_ID, **params, "apikey": self._api_key}
        )
        response.raise_for_status()
        payload = response.json()
        if not isinstance(payload, dict) or str(payload.get("status")) not in {"0", "1"}:
            raise EtherscanError(f"unexpected envelope: {payload!r}")
        # status=0 KHÔNG phải lúc nào cũng là "hết dữ liệu": rate limit / key sai / endpoint cũ cũng
        # trả status=0 → phải raise (tenacity retry) thay vì lặng lẽ bỏ qua cả ví
        if str(payload.get("status")) == "0" and not str(payload.get("message", "")).startswith(
            NO_DATA_MESSAGES
        ):
            raise EtherscanError(
                f"Etherscan lỗi: {payload.get('message')} — {payload.get('result')}"
            )
        return payload

    def block_by_time(self, timestamp: int) -> int:
        """Block gần nhất ≤ timestamp (dùng cho --days)."""
        payload = self._get(
            {
                "module": "block",
                "action": "getblocknobytime",
                "timestamp": timestamp,
                "closest": "before",
            }
        )
        return int(payload["result"])

    def account_txs(
        self, address: str, start_block: int, end_block: int, page: int, offset: int
    ) -> dict:
        return self._get(
            {
                "module": "account",
                "action": "txlist",
                "address": address,
                "startblock": start_block,
                "endblock": end_block,
                "page": page,
                "offset": offset,
                "sort": "asc",
            }
        )

    def token_transfers(
        self, address: str, start_block: int, end_block: int, page: int, offset: int
    ) -> dict:
        return self._get(
            {
                "module": "account",
                "action": "tokentx",
                "address": address,
                "startblock": start_block,
                "endblock": end_block,
                "page": page,
                "offset": offset,
                "sort": "asc",
            }
        )


def transform_tx(entry: dict) -> dict | None:
    """Native ETH transfer từ `action=txlist`. Bỏ qua contract call (value = 0)."""
    value = int(entry.get("value") or 0)
    if value <= 0:
        return None
    to_address = (entry.get("to") or "").lower() or None
    return {
        "tx_hash": entry["hash"].lower(),
        "log_index": 0,
        "block_number": int(entry["blockNumber"]),
        "block_time": int(entry["timeStamp"]),
        "from_address": entry["from"].lower(),
        "to_address": to_address,
        "token_symbol": "ETH",
        "token_address": None,
        "amount_raw": str(value),
        "decimals": 18,
    }


def transform_token_tx(entry: dict) -> dict | None:
    """ERC-20 transfer từ `action=tokentx`. Lọc theo whitelist token v1."""
    symbol = (entry.get("tokenSymbol") or "").upper()
    if symbol not in TOKEN_WHITELIST:
        return None
    to_address = (entry.get("to") or "").lower() or None
    return {
        "tx_hash": entry["hash"].lower(),
        "log_index": int(entry.get("logIndex") or 0),
        "block_number": int(entry["blockNumber"]),
        "block_time": int(entry["timeStamp"]),
        "from_address": entry["from"].lower(),
        "to_address": to_address,
        "token_symbol": symbol,
        "token_address": (entry.get("contractAddress") or "").lower() or None,
        "amount_raw": str(int(entry.get("value") or 0)),
        "decimals": int(entry.get("tokenDecimal") or 0),
    }
