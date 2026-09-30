"""Unit test transform Etherscan → canonical (pure functions, không network)."""

from __future__ import annotations

from simulator.backfill.etherscan import transform_token_tx, transform_tx

NATIVE_TX = {
    "hash": "0xABC",
    "blockNumber": "21000000",
    "timeStamp": "1727300100",
    "from": "0xAAA",
    "to": "0xBBB",
    "value": "5000000000000000000",
}

TOKEN_TX = {
    "hash": "0xDEF",
    "logIndex": "3",
    "blockNumber": "21000001",
    "timeStamp": "1727300112",
    "from": "0xAAA",
    "to": "0xBBB",
    "value": "15000000",
    "tokenSymbol": "USDT",
    "tokenDecimal": "6",
    "contractAddress": "0xdac17f958d2ee523a2206206994597c13d831ec7",
}


def test_native_tx_transforms_to_canonical() -> None:
    row = transform_tx(NATIVE_TX)
    assert row == {
        "tx_hash": "0xabc",
        "log_index": 0,
        "block_number": 21000000,
        "block_time": 1727300100,
        "from_address": "0xaaa",
        "to_address": "0xbbb",
        "token_symbol": "ETH",
        "token_address": None,
        "amount_raw": "5000000000000000000",
        "decimals": 18,
    }


def test_zero_value_contract_call_is_skipped() -> None:
    assert transform_tx({**NATIVE_TX, "value": "0"}) is None


def test_contract_creation_maps_to_null_address() -> None:
    row = transform_tx({**NATIVE_TX, "to": ""})
    assert row["to_address"] is None


def test_whitelisted_token_tx_transforms() -> None:
    row = transform_token_tx(TOKEN_TX)
    assert row is not None
    assert row["token_symbol"] == "USDT"
    assert row["log_index"] == 3
    assert row["amount_raw"] == "15000000"
    assert row["decimals"] == 6


def test_non_whitelisted_token_is_dropped() -> None:
    shib = {**TOKEN_TX, "tokenSymbol": "SHIB"}
    assert transform_token_tx(shib) is None


def test_addresses_lowercased() -> None:
    row = transform_token_tx(TOKEN_TX)
    assert row["from_address"] == "0xaaa"
    assert row["to_address"] == "0xbbb"
    assert row["token_address"] == "0xdac17f958d2ee523a2206206994597c13d831ec7"
