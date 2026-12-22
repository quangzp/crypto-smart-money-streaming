from __future__ import annotations

from decimal import Decimal, InvalidOperation
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator

SCHEMA_VERSION = "v1"
TOKEN_WHITELIST = ("ETH", "USDT", "USDC", "WBTC")
TOKEN_CONTRACTS = {
    "USDT": "0xdac17f958d2ee523a2206206994597c13d831ec7",
    "USDC": "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48",
    "WBTC": "0x2260fac5e5542a773aa44fbcfedf7c193bc2c599",
}
SOURCES = ("etherscan", "rpc", "synthetic", "replay", "lab")

_ADDRESS_PATTERN = r"^0x[0-9a-f]{40}$"
_TX_HASH_PATTERN = r"^0x[0-9a-f]{64}$"
_DECIMAL_DIGITS_PATTERN = r"^[0-9]+$"


class InvalidTransferError(ValueError):
    def __init__(self, message: str, reasons: list[str]) -> None:
        super().__init__(message)
        self.reasons = reasons


class Transfer(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    schema_version: Literal["v1"]
    tx_hash: str = Field(pattern=_TX_HASH_PATTERN)
    log_index: int = Field(ge=0)
    block_number: int = Field(ge=0)
    block_time: int = Field(ge=0)
    from_address: str = Field(pattern=_ADDRESS_PATTERN)
    to_address: str | None = Field(pattern=_ADDRESS_PATTERN)
    token_symbol: Literal["ETH", "USDT", "USDC", "WBTC"]
    token_address: str | None = Field(pattern=_ADDRESS_PATTERN)
    amount: Decimal = Field(gt=0)
    amount_raw: str = Field(pattern=_DECIMAL_DIGITS_PATTERN)
    price_usd: float = Field(ge=0)
    value_usd: float = Field(ge=0)
    source: Literal["etherscan", "rpc", "synthetic", "replay", "lab"]

    @field_validator("amount", mode="before")
    @classmethod
    def _amount_must_be_decimal_string(cls, value: object) -> object:
        if not isinstance(value, str):
            raise ValueError("amount must be a decimal string")
        try:
            Decimal(value)
        except InvalidOperation as exc:
            raise ValueError("amount must be a valid decimal string") from exc
        return value

    @model_validator(mode="after")
    def _check_token_address(self) -> Transfer:
        if self.token_symbol == "ETH" and self.token_address is not None:
            raise ValueError("token_address must be null for native ETH transfers")
        if self.token_symbol != "ETH" and self.token_address is None:
            raise ValueError("token_address is required for ERC-20 transfers")
        return self

    @property
    def dedup_key(self) -> str:
        return f"{self.tx_hash}:{self.log_index}"

    @property
    def is_contract_creation(self) -> bool:
        return self.to_address is None


def parse_transfer(raw: str | bytes) -> Transfer:
    try:
        return Transfer.model_validate_json(raw)
    except ValidationError as exc:
        reasons = [
            "{} at {}: {}".format(err["type"], ".".join(str(loc) for loc in err["loc"]), err["msg"])
            for err in exc.errors()
        ]
        raise InvalidTransferError("transfer rejected: " + "; ".join(reasons), reasons) from exc
