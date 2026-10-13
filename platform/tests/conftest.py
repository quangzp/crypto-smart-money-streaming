from __future__ import annotations

import hashlib

import pytest

from smplatform.labels import Label, LabelRegistry

BINANCE_HOT = "0x" + "b1" * 20
BINANCE_COLD = "0x" + "b2" * 20
COINBASE = "0x" + "c1" * 20
WINTERMUTE = "0x" + "a1" * 20
WINTERMUTE_2 = "0x" + "a2" * 20
RETAIL = "0x" + "e1" * 20
T0 = 1_790_000_000 - 1_790_000_000 % 86400  # đầu một ngày UTC


@pytest.fixture
def labels() -> LabelRegistry:
    return LabelRegistry(
        [
            Label(BINANCE_HOT, "Binance", "CEX", "Binance 14"),
            Label(BINANCE_COLD, "Binance", "CEX", "Binance 8"),
            Label(COINBASE, "Coinbase", "CEX", "Coinbase 10"),
            Label(WINTERMUTE, "Wintermute", "FUND_MM", "Wintermute 1"),
            Label(WINTERMUTE_2, "Wintermute", "FUND_MM", "Wintermute 2"),
        ]
    )


_seq = {"n": 0}


def transfer(
    src: str, dst: str, amount: float, ts: int, token: str = "ETH", price: float = 2000.0
) -> dict:
    _seq["n"] += 1
    return {
        "tx_hash": "0x" + hashlib.sha256(str(_seq["n"]).encode()).hexdigest(),
        "log_index": 0,
        "block_number": ts // 12,
        "block_time": ts,
        "from_address": src,
        "to_address": dst,
        "token_symbol": token,
        "amount": str(amount),
        "value_usd": amount * price,
    }
