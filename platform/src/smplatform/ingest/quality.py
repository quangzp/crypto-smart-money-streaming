"""Quality gate: bản ghi Data API v1 → ``Transfer`` v1 hợp lệ, hoặc bị loại vào DLQ kèm lý do.

Quy tắc (boundary-contract §3 + schema transfer_v1):
- ``to_address = null`` (contract creation) → quarantine (không phải chuyển tiền giữa 2 ví)
- ``amount = amount_raw / 10^decimals`` phải > 0; token trong whitelist
- ``value_usd = amount × giá giờ gần nhất`` (PriceBook); thiếu giá → DLQ ``missing_price``
- schema Transfer v1 (pydantic, extra=forbid) là chốt chặn cuối
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from decimal import Decimal

from smplatform.contracts.transfer import TOKEN_WHITELIST, InvalidTransferError, parse_transfer
from smplatform.market import PriceBook


@dataclass(frozen=True)
class Rejected:
    raw: dict
    reasons: list[str]

    def to_record(self, source_address: str) -> dict:
        return {
            "schema_version": "v1",
            "source_address": source_address,
            "reasons": self.reasons,
            "raw": self.raw,
        }


def to_transfer(raw: dict, prices: PriceBook, source: str = "replay") -> dict | Rejected:
    if raw.get("to_address") is None:
        return Rejected(raw, ["contract_creation: to_address null — quarantine"])
    token = raw.get("token_symbol")
    if token not in TOKEN_WHITELIST:
        return Rejected(raw, [f"token_not_whitelisted: {token}"])
    try:
        amount = Decimal(str(raw["amount_raw"])) / (Decimal(10) ** int(raw["decimals"]))
    except (KeyError, ValueError, ArithmeticError) as exc:
        return Rejected(raw, [f"bad_amount: {exc}"])
    price = prices.price_at(token, int(raw.get("block_time", 0)))
    if price is None:
        return Rejected(raw, [f"missing_price: {token} @ {raw.get('block_time')}"])

    record = {
        "schema_version": "v1",
        "tx_hash": raw.get("tx_hash"),
        "log_index": raw.get("log_index"),
        "block_number": raw.get("block_number"),
        "block_time": raw.get("block_time"),
        "from_address": raw.get("from_address"),
        "to_address": raw.get("to_address"),
        "token_symbol": token,
        "token_address": raw.get("token_address"),
        "amount": format(amount.normalize(), "f"),
        "amount_raw": str(raw.get("amount_raw")),
        "price_usd": float(price),
        "value_usd": float(amount) * float(price),
        "source": source,
    }
    try:
        parse_transfer(json.dumps(record))  # chốt chặn: đúng schema v1 mới được vào Kafka
    except InvalidTransferError as exc:
        return Rejected(raw, exc.reasons)
    return record
