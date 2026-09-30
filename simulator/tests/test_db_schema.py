"""Schema v2: migrate idempotent, CHECK whitelist token, v1→v2 giữ data raw."""

from __future__ import annotations

import json
import sqlite3

import pytest

from simulator.db import (
    SCHEMA_VERSION,
    connect,
    load_raw,
    save_raw,
    upsert_transfers,
)


def _canonical_row(**overrides) -> dict:
    row = {
        "tx_hash": "0x" + "11" * 32,
        "log_index": 0,
        "block_number": 100,
        "block_time": 1727300100,
        "from_address": "0x" + "aa" * 20,
        "to_address": "0x" + "bb" * 20,
        "token_symbol": "USDT",
        "token_address": "0xdac17f958d2ee523a2206206994597c13d831ec7",
        "amount_raw": "1000",
        "decimals": 6,
    }
    row.update(overrides)
    return row


def test_migrate_is_idempotent(tmp_path) -> None:
    db = tmp_path / "s.db"
    conn = connect(db)
    assert conn.execute("SELECT value FROM db_meta WHERE key = 'schema_version'").fetchone()[
        "value"
    ] == str(SCHEMA_VERSION)
    reopened = connect(db)
    version = reopened.execute("SELECT value FROM db_meta WHERE key = 'schema_version'").fetchone()[
        "value"
    ]
    assert version == str(SCHEMA_VERSION)


def test_token_whitelist_check(tmp_path) -> None:
    conn = connect(tmp_path / "s.db")
    with pytest.raises(sqlite3.IntegrityError):
        upsert_transfers(conn, [_canonical_row(token_symbol="DOGE")])


def test_expected_indexes_present(tmp_path) -> None:
    conn = connect(tmp_path / "s.db")
    names = {
        row["name"] for row in conn.execute("SELECT name FROM sqlite_master WHERE type = 'index'")
    }
    assert {
        "idx_transfers_block",
        "idx_transfers_from_block",
        "idx_transfers_to_block",
        "idx_raw_addr",
    } <= names


def test_v1_raw_payload_migrated_to_zlib(tmp_path) -> None:
    db = tmp_path / "legacy.db"
    legacy = sqlite3.connect(db)
    legacy.execute(
        """
        CREATE TABLE raw_etherscan (
            id         INTEGER PRIMARY KEY AUTOINCREMENT,
            address    TEXT    NOT NULL,
            module     TEXT    NOT NULL,
            fetched_at INTEGER NOT NULL,
            payload    TEXT    NOT NULL
        )
        """
    )
    legacy.execute(
        "INSERT INTO raw_etherscan (address, module, fetched_at, payload) VALUES (?, ?, ?, ?)",
        ("0x" + "aa" * 20, "txlist", 1727300100, json.dumps({"status": "1", "result": []})),
    )
    legacy.commit()
    legacy.close()

    conn = connect(db)
    assert load_raw(conn, 1) == {"status": "1", "result": []}
    names = {row["name"] for row in conn.execute("PRAGMA table_info(raw_etherscan)")}
    assert "payload_zlib" in names
    assert "payload" not in names


def test_save_load_raw_roundtrip(tmp_path) -> None:
    conn = connect(tmp_path / "s.db")
    payload = {"status": "1", "message": "OK", "result": [{"hash": "0xabc"}]}
    save_raw(conn, "0x" + "aa" * 20, "tokentx", payload)
    assert load_raw(conn, 1) == payload


def test_upsert_transfers_returns_inserted_delta(tmp_path) -> None:
    conn = connect(tmp_path / "s.db")
    assert upsert_transfers(conn, [_canonical_row()]) == 1
    assert upsert_transfers(conn, [_canonical_row()]) == 0
