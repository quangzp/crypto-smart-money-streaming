"""Quality gate: raw transfer của Data API v1 → Transfer v1 (contract nội bộ).

Ba lối ra:
- ``accepted`` — hợp lệ, đã join giá → bronze + Kafka ``transfers.v1``.
- ``quarantined`` — hợp lệ schema nhưng ngoài pipeline nghiệp vụ (contract
  creation, ``to_address`` null): vẫn ghi bronze (history đầy đủ), KHÔNG vào
  topic chính (boundary contract §2.2); log + metric kèm lý do.
- ``rejected`` — sai schema: bỏ, chỉ log + metric kèm lý do (bản gốc còn
  trong raw zone).
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal, InvalidOperation

from smplatform.contracts.transfer import SOURCES, Transfer, parse_transfer

REASON_CONTRACT_CREATION = "contract_creation"


@dataclass(frozen=True)
class GateResult:
    transfer: Transfer | None
    accepted: bool
    reason: str | None
    raw_json: str


def _amount(amount_raw: str, decimals: int) -> Decimal:
    try:
        return Decimal(amount_raw).scaleb(-decimals)
    except InvalidOperation as exc:
        raise ValueError(f"amount_raw không hợp lệ: {amount_raw!r}") from exc


def build_transfer(
    raw: dict,
    price_usd: float,
    value_usd: float,
    source: str = "rpc",
) -> str:
    """Raw dict → JSON Transfer v1 (raise ValueError với lý do nếu sai schema)."""
    if source not in SOURCES:
        raise ValueError(f"source không hợp lệ: {source!r}")
    amount = _amount(raw["amount_raw"], int(raw["decimals"]))
    record = {
        "schema_version": "v1",
        "tx_hash": raw["tx_hash"],
        "log_index": int(raw["log_index"]),
        "block_number": int(raw["block_number"]),
        "block_time": int(raw["block_time"]),
        "from_address": raw["from_address"],
        "to_address": raw.get("to_address"),
        "token_symbol": raw["token_symbol"],
        "token_address": raw.get("token_address"),
        "amount": format(amount, "f"),
        "amount_raw": str(raw["amount_raw"]),
        "price_usd": price_usd,
        "value_usd": value_usd,
        "source": source,
    }
    parse_transfer(_dumps(record))  # validate, raise InvalidTransferError kèm reasons
    return _dumps(record)


def _dumps(record: dict) -> str:
    import json

    return json.dumps(record, separators=(",", ":"), sort_keys=True)


def gate(raw: dict, prices, source: str = "rpc") -> GateResult:
    """Đánh giá 1 raw transfer. ``prices``: PriceTable (hoặc object có ``.value``)."""
    try:
        amount = _amount(raw["amount_raw"], int(raw["decimals"]))
        value_usd = prices.value(raw["token_symbol"], int(raw["block_time"]), amount)
        price_usd = prices.price(raw["token_symbol"], int(raw["block_time"]))
        raw_json = build_transfer(raw, price_usd, value_usd, source)
    except (KeyError, TypeError, ValueError) as exc:
        return GateResult(None, accepted=False, reason=f"invalid: {exc}", raw_json=_dumps(raw))
    if raw.get("to_address") is None:
        return GateResult(None, accepted=False, reason=REASON_CONTRACT_CREATION, raw_json=raw_json)
    transfer = parse_transfer(raw_json)
    return GateResult(transfer, accepted=True, reason=None, raw_json=raw_json)
