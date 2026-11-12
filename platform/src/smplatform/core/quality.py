from __future__ import annotations

import json
from dataclasses import dataclass
from decimal import Decimal

from smplatform.core.pricing import PriceBook
from smplatform.core.transfer import (
    TOKEN_CONTRACTS,
    TOKEN_WHITELIST,
    InvalidTransferError,
    parse_transfer,
)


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
    contract = (raw.get("token_address") or "").lower()
    if token in TOKEN_CONTRACTS and contract != TOKEN_CONTRACTS[token]:
        return Rejected(raw, [f"token_contract_mismatch: {token} giả mạo @ {contract or 'null'}"])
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
        parse_transfer(json.dumps(record))
    except InvalidTransferError as exc:
        return Rejected(raw, exc.reasons)
    return record
