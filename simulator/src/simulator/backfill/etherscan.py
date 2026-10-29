from __future__ import annotations

import logging
import math
import os
import re
import time
from urllib.parse import quote, quote_plus

import httpx
from tenacity import (
    retry,
    retry_if_exception,
    stop_after_attempt,
    wait_exponential,
)

from simulator.storage.sqlite import TOKEN_CONTRACTS, TOKEN_WHITELIST

DEFAULT_BASE_URL = os.environ.get("ETHERSCAN_API_BASE", "https://api.etherscan.io/v2/api")
DEFAULT_CHAIN_ID = 1
NO_DATA_MESSAGES = ("No transactions found", "No records found", "No token transfers found")

# Các mẫu thông báo lỗi khi API Key không có quyền hoặc chain không được hỗ trợ trên Etherscan V2
ACCESS_OR_CHAIN_ERROR_PATTERNS = (
    "invalid api key",
    "missing or invalid chainid",
    "missing or unsupported chainid",
    "endpoint not available",
    "action not available",
    "chain not supported",
    "chainid not configured",
    "query parameter chainid is invalid",
    "access denied",
    "unauthorized",
    "not available for tier",
    "tier does not support",
    "free api plan does not support",
    "free api access is not supported",
    "please upgrade your api plan",
    "upgrade your api plan",
    "not supported for this chain",
    "upgrade to pro",
    "plan does not allow",
    "api key does not have access",
)


class EtherscanError(RuntimeError): ...


class EtherscanAccessError(EtherscanError):
    """Lỗi khi API key không có quyền truy cập chain hoặc chain không được hỗ trợ."""

    ...


class EtherscanRequestLimitError(EtherscanError):
    """The configured HTTP request budget was exhausted; resume is safe."""


class _KeyFilter(logging.Filter):
    def __init__(self, key: str):
        super().__init__()
        self.key = key

    def clean(self, message: str) -> str:
        for value in sorted(
            {self.key, quote(self.key, safe=""), quote_plus(self.key)}, key=len, reverse=True
        ):
            if value:
                message = message.replace(value, "[REDACTED]")
        return re.sub(r"(?i)(apikey=)[^&\s'\"<>]+", r"\1[REDACTED]", message)

    def filter(self, record: logging.LogRecord) -> bool:
        record.msg = self.clean(record.getMessage())
        record.args = ()
        return True


def _should_retry(exc: BaseException) -> bool:
    if isinstance(exc, (EtherscanAccessError, EtherscanRequestLimitError)):
        return False
    return isinstance(exc, (httpx.HTTPError, EtherscanError))


class TokenBucket:
    def __init__(self, rate_per_sec: float) -> None:
        if not math.isfinite(rate_per_sec) or rate_per_sec <= 0:
            raise ValueError("pace_per_sec phải là số hữu hạn > 0")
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
        chain_id: int = DEFAULT_CHAIN_ID,
        base_url: str | None = None,
        pace_per_sec: float = 5.0,
        timeout: float = 30.0,
        max_requests: int | None = None,
    ) -> None:
        if max_requests is not None and max_requests <= 0:
            raise ValueError("max_requests phải > 0")
        self._api_key = api_key
        self._chain_id = int(chain_id)
        self._base_url = base_url or os.environ.get("ETHERSCAN_API_BASE", DEFAULT_BASE_URL)
        self._bucket = TokenBucket(pace_per_sec)
        self._client = httpx.Client(timeout=timeout)
        self.max_requests = max_requests
        self.request_count = 0
        self._key_filter = _KeyFilter(api_key)
        logging.getLogger("httpx").addFilter(self._key_filter)

    def close(self) -> None:
        self._client.close()
        logging.getLogger("httpx").removeFilter(self._key_filter)

    @property
    def chain_id(self) -> int:
        return self._chain_id

    @retry(
        retry=retry_if_exception(_should_retry),
        wait=wait_exponential(multiplier=1, min=1, max=30),
        stop=stop_after_attempt(6),
        reraise=True,
    )
    def _get(self, params: dict) -> dict:
        if self.max_requests is not None and self.request_count >= self.max_requests:
            raise EtherscanRequestLimitError(f"Đã dùng {self.request_count} HTTP request")
        self._bucket.wait()
        self.request_count += 1
        try:
            response = self._client.get(
                self._base_url,
                params={"chainid": self._chain_id, **params, "apikey": self._api_key},
            )
            response.raise_for_status()
        except httpx.HTTPError as exc:
            clean_msg = self._key_filter.clean(str(exc))
            if isinstance(exc, httpx.HTTPStatusError) and exc.response.status_code in {401, 403}:
                raise EtherscanAccessError(clean_msg) from None
            raise httpx.HTTPError(clean_msg) from None

        try:
            payload = response.json()
        except ValueError:
            raise EtherscanError("Etherscan trả dữ liệu không phải JSON.") from None
        if not isinstance(payload, dict) or str(payload.get("status")) not in {"0", "1"}:
            raise EtherscanError("Etherscan trả envelope không hợp lệ.")
        if str(payload.get("status")) == "0":
            msg = str(payload.get("message") or "")
            result = str(payload.get("result") or "")
            combined = f"{msg} {result}".lower()
            if (
                str(payload.get("message", "")).startswith(NO_DATA_MESSAGES)
                or result in NO_DATA_MESSAGES
            ):
                return {**payload, "result": []}
            detail = self._key_filter.clean(f"{msg} — {result}")
            if any(pattern in combined for pattern in ACCESS_OR_CHAIN_ERROR_PATTERNS):
                raise EtherscanAccessError(
                    f"Etherscan API lỗi quyền truy cập hoặc chain không hỗ trợ (chain_id={self._chain_id}): "
                    f"{detail}"
                )
            raise EtherscanError(f"Etherscan lỗi (chain_id={self._chain_id}): {detail}")
        return payload

    def block_by_time(self, timestamp: int) -> int:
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
        self,
        address: str,
        start_block: int,
        end_block: int,
        page: int,
        offset: int,
        contract: str | None = None,
    ) -> dict:
        params = {"contractaddress": contract} if contract else {}
        return self._get(
            {
                "module": "account",
                "action": "tokentx",
                **params,
                "address": address,
                "startblock": start_block,
                "endblock": end_block,
                "page": page,
                "offset": offset,
                "sort": "asc",
            }
        )


def transform_tx(entry: dict, native_symbol: str = "ETH", decimals: int = 18) -> dict | None:
    if str(entry.get("isError", "0")) == "1" or str(entry.get("txreceipt_status", "1")) == "0":
        return None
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
        "token_symbol": native_symbol,
        "token_address": None,
        "amount_raw": str(value),
        "decimals": decimals,
    }


def transform_token_tx(
    entry: dict,
    token_whitelist: tuple[str, ...] | set[str] | list[str] | None = None,
    token_contracts: dict[str, str] | None = None,
) -> dict | None:
    whitelist = TOKEN_WHITELIST if token_whitelist is None else set(token_whitelist)
    contracts = TOKEN_CONTRACTS if token_contracts is None else token_contracts

    symbol = (entry.get("tokenSymbol") or "").upper()
    contract = (entry.get("contractAddress") or "").lower()
    if symbol not in whitelist or contracts.get(symbol) != contract:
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
        "token_address": contract,
        "amount_raw": str(int(entry.get("value") or 0)),
        "decimals": int(entry.get("tokenDecimal") or 0),
    }
