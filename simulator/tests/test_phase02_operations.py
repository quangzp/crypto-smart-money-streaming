from __future__ import annotations

import logging
import runpy
import sqlite3
from argparse import Namespace
from pathlib import Path

import httpx
import pytest
import yaml
from tenacity import stop_after_attempt, wait_none

from simulator.backfill import cli
from simulator.backfill.etherscan import (
    EtherscanAccessError,
    EtherscanClient,
    EtherscanError,
    EtherscanRequestLimitError,
    transform_tx,
)
from simulator.storage.sqlite import connect, get_progress

ADDRESS = "0x" + "aa" * 20
OTHER = "0x" + "bb" * 20
ROOT = Path(__file__).resolve().parents[2]


def transfer(index=0, block=100):
    return {
        "hash": f"0x{index:064x}",
        "blockNumber": str(block),
        "timeStamp": "1727300000",
        "from": ADDRESS,
        "to": OTHER,
        "value": "1234567890123456789",
        "isError": "0",
        "txreceipt_status": "1",
    }


def mock_client(handler, **kwargs):
    client = EtherscanClient(api_key="review-secret/a+b?", pace_per_sec=10000, **kwargs)
    client._client.close()
    client._client = httpx.Client(transport=httpx.MockTransport(handler))
    return client


@pytest.mark.parametrize("http_status", [401, 403])
def test_http_permission_errors_stop_without_retry(http_status):
    calls = []

    def handler(request):
        calls.append(request)
        return httpx.Response(http_status)

    client = mock_client(handler)
    try:
        with pytest.raises(EtherscanAccessError):
            client.account_txs(ADDRESS, 100, 101, 1, 10)
        assert len(calls) == 1
    finally:
        client.close()


def test_retry_rate_limit_respects_request_budget():
    calls = []

    def handler(request):
        calls.append(request)
        return httpx.Response(
            200,
            json={
                "status": "0",
                "message": "NOTOK",
                "result": "Max rate limit reached",
            },
        )

    client = mock_client(handler, max_requests=2)
    try:
        with pytest.raises(EtherscanRequestLimitError):
            EtherscanClient._get.retry_with(wait=wait_none())(client, {"module": "account"})
        assert client.request_count == len(calls) == 2
    finally:
        client.close()


def test_no_data_message_in_result_is_not_retried():
    client = mock_client(
        lambda request: httpx.Response(
            200,
            json={
                "status": "0",
                "message": "NOTOK",
                "result": "No transactions found",
            },
        )
    )
    try:
        assert client.account_txs(ADDRESS, 100, 101, 1, 10)["result"] == []
        assert client.request_count == 1
    finally:
        client.close()


def test_httpx_info_logs_redact_encoded_key(caplog):
    client = mock_client(
        lambda request: httpx.Response(
            200,
            json={
                "status": "1",
                "message": "OK",
                "result": [],
            },
        )
    )
    try:
        with caplog.at_level(logging.INFO, logger="httpx"):
            client.account_txs(ADDRESS, 100, 101, 1, 10)
        assert "[REDACTED]" in caplog.text
        assert "review-secret" not in caplog.text
    finally:
        client.close()


@pytest.mark.parametrize("payload", [[], {"secret": "not-an-envelope"}])
def test_malformed_api_envelope_never_looks_successful(payload):
    client = mock_client(lambda request: httpx.Response(200, json=payload))
    try:
        with pytest.raises(EtherscanError, match="envelope"):
            EtherscanClient._get.retry_with(stop=stop_after_attempt(1))(client, {})
    finally:
        client.close()


@pytest.mark.parametrize("flag", [{"isError": "1"}, {"txreceipt_status": "0"}])
def test_reverted_native_transfer_is_excluded(flag):
    assert transform_tx({**transfer(), **flag}, native_symbol="BNB") is None


@pytest.fixture
def cli_env(tmp_path, monkeypatch):
    seed = tmp_path / "seed.yaml"
    seed.write_text(yaml.safe_dump({"chain_id": 56, "addresses": [ADDRESS, OTHER]}))
    env = tmp_path / ".env"
    env.write_text('ETHERSCAN_API_KEY="file-key" # local test\n')
    original = cli.load_env_safely
    monkeypatch.setattr(cli, "load_env_safely", lambda: original(env))
    monkeypatch.delenv("ETHERSCAN_API_KEY", raising=False)
    clients = []

    class OfflineClient:
        def __init__(self, **kwargs):
            self.kwargs = kwargs
            self.addresses = []
            self.bounds = []
            self.closed = False
            self.timestamps = []
            clients.append(self)

        def account_txs(self, address, start, end, page, offset):
            self.addresses.append(address)
            self.bounds.append((start, end))
            return {"status": "1", "message": "OK", "result": []}

        def block_by_time(self, timestamp):
            self.timestamps.append(timestamp)
            return 100 if len(self.timestamps) == 1 else 102

        def close(self):
            self.closed = True

    monkeypatch.setattr(cli, "EtherscanClient", OfflineClient)
    args = [
        "--chain",
        "bsc",
        "--addresses",
        str(seed),
        "--db",
        str(tmp_path / "sample.db"),
        "--start-block",
        "100",
        "--end-block",
        "102",
    ]
    return args, clients, env, seed


@pytest.mark.parametrize(
    ("environment", "argument", "expected"),
    [
        (None, None, "file-key"),
        ("environment-key", None, "environment-key"),
        ("environment-key", "argument-key", "argument-key"),
    ],
)
def test_cli_key_priority_and_no_secret_in_output(
    cli_env, monkeypatch, capsys, environment, argument, expected
):
    args, clients, _, _ = cli_env
    if environment:
        monkeypatch.setenv("ETHERSCAN_API_KEY", environment)
    if argument:
        args += ["--api-key", argument]
    assert cli.main(args + ["--limit-addresses", "1", "--max-requests", "4"]) == 0
    assert clients[0].kwargs["api_key"] == expected
    assert clients[0].kwargs["max_requests"] == 4
    assert clients[0].addresses == [ADDRESS]
    assert clients[0].closed
    output = capsys.readouterr()
    for key in ("file-key", "environment-key", "argument-key"):
        assert key not in output.out + output.err


def test_default_dotenv_comes_from_repo_when_cwd_differs(tmp_path, monkeypatch):
    root = tmp_path / "repo"
    root.mkdir()
    (root / ".env").write_text("ETHERSCAN_API_KEY=root-key\n")
    monkeypatch.setattr(cli, "__file__", str(root / "simulator/src/simulator/backfill/cli.py"))
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("ETHERSCAN_API_KEY", raising=False)
    cli.load_env_safely()
    import os

    assert os.environ["ETHERSCAN_API_KEY"] == "root-key"


@pytest.mark.parametrize(
    "extra",
    [
        ["--limit-addresses", "0"],
        ["--max-requests", "0"],
        ["--days", "-1"],
        ["--pace", "0"],
        ["--pace", "nan"],
        ["--offset", "0"],
        ["--offset", "1001"],
        ["--start-block", "-1"],
        ["--start-block", "103"],
    ],
)
def test_bad_arguments_stop_before_db_or_network(cli_env, extra):
    args, clients, _, seed = cli_env
    with pytest.raises(SystemExit) as error:
        cli.main(args + extra)
    assert error.value.code == 2
    assert not clients
    assert not (seed.parent / "sample.db").exists()


def test_cli_rejects_seed_for_another_chain(cli_env):
    args, clients, _, seed = cli_env
    seed.write_text(yaml.safe_dump({"chain_id": 8453, "addresses": [ADDRESS]}))
    with pytest.raises(SystemExit):
        cli.main(args)
    assert not clients


@pytest.mark.parametrize(
    "contents",
    [
        "",
        "addresses: []",
        "addresses: [123]",
        "addresses: [bad]",
        "addresses: broken",
        "addresses: [",
    ],
)
def test_missing_or_malformed_wallets_stop_before_network(cli_env, contents):
    args, clients, _, seed = cli_env
    seed.write_text(contents)
    with pytest.raises(SystemExit):
        cli.main(args)
    assert not clients


def test_missing_key_stops_before_network(cli_env):
    args, clients, env, _ = cli_env
    env.write_text("")
    with pytest.raises(SystemExit):
        cli.main(args)
    assert not clients


def test_days_resolves_both_start_and_end_snapshot(cli_env):
    args, clients, _, _ = cli_env
    assert cli.main(args + ["--days", "1", "--end-block", str(cli.END_BLOCK_SENTINEL)]) == 0
    assert clients[0].bounds == [(100, 102), (100, 102)]
    assert len(clients[0].timestamps) == 2


@pytest.mark.parametrize("has_metadata", [False, True])
def test_rejected_db_is_not_migrated_or_modified(tmp_path, has_metadata):
    path = tmp_path / "legacy.db"
    db = sqlite3.connect(path)
    if has_metadata:
        db.execute("CREATE TABLE db_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
        db.executemany(
            "INSERT INTO db_meta VALUES (?, ?)", [("chain_id", "1"), ("schema_version", "2")]
        )
    else:
        db.execute("CREATE TABLE backfill_progress (address TEXT)")
        db.execute("INSERT INTO backfill_progress VALUES (?)", (ADDRESS,))
    db.commit()
    before = list(db.iterdump())
    db.close()
    with pytest.raises(ValueError):
        connect(path, chain_id=56, chain_name="bsc")
    with sqlite3.connect(path) as db:
        assert list(db.iterdump()) == before


@pytest.mark.parametrize(
    "chain_id,symbol", [(1, "ETH"), (8453, "ETH"), (56, "BNB"), (43114, "AVAX")]
)
@pytest.mark.parametrize("interrupt_before_watermark", [False, True])
def test_interruption_mid_block_resumes_every_hash_once(
    tmp_path, monkeypatch, chain_id, symbol, interrupt_before_watermark
):
    # Five transactions share a block, spanning three pages; the next block has three.
    rows = [transfer(i, 100 if i < 5 else 101) for i in range(8)]
    path = tmp_path / "resume.db"
    args = Namespace(start_block=100, end_block=101, offset=2, raw=False)

    class Pages:
        def __init__(self, interrupt=False):
            self.calls = 0
            self.interrupt = interrupt

        def account_txs(self, address, start, end, page, offset):
            self.calls += 1
            if self.interrupt and self.calls == 2:
                raise KeyboardInterrupt
            available = [r for r in rows if start <= int(r["blockNumber"]) <= end]
            return {
                "status": "1",
                "message": "OK",
                "result": available[(page - 1) * offset : page * offset],
            }

    db = connect(path, chain_id=chain_id)
    original = cli.record_progress
    if interrupt_before_watermark:

        def interrupt(*args):
            raise KeyboardInterrupt

        monkeypatch.setattr(cli, "record_progress", interrupt)
    with pytest.raises(KeyboardInterrupt):
        cli.backfill_module(
            Pages(interrupt=True), db, ADDRESS, "txlist", args, native_symbol=symbol
        )
    assert db.execute("SELECT count(*) FROM transfers").fetchone()[0] == 2
    assert get_progress(db, ADDRESS, "txlist") == (None if interrupt_before_watermark else 99)
    db.close()
    monkeypatch.setattr(cli, "record_progress", original)

    db = connect(path, chain_id=chain_id)
    assert cli.backfill_module(Pages(), db, ADDRESS, "txlist", args, native_symbol=symbol) == 6
    stored = db.execute("SELECT tx_hash, token_symbol, amount_raw FROM transfers").fetchall()
    assert {r["tx_hash"] for r in stored} == {r["hash"] for r in rows}
    assert all(r["token_symbol"] == symbol and r["amount_raw"] == rows[0]["value"] for r in stored)
    assert cli.backfill_module(Pages(), db, ADDRESS, "txlist", args, native_symbol=symbol) == 0
    assert db.execute("SELECT count(*) FROM transfers").fetchone()[0] == 8
    db.close()


@pytest.mark.parametrize("out_flag", ["--out", "--output"])
def test_documented_seed_export_works_offline(tmp_path, out_flag):
    script = runpy.run_path(
        str(ROOT / "simulator/scripts/build_seed_addresses.py"), run_name="review"
    )
    csv = tmp_path / "accounts.csv"
    csv.write_text(
        f"address,chainId,label,nameTag\n{ADDRESS},56,wintermute,Wintermute\n"
        f"{ADDRESS},56,wintermute,Wintermute\n{OTHER},8453,coinbase,Coinbase\n"
    )
    output = tmp_path / "seed.yaml"
    assert (
        script["main"](["--chain", "bsc", "--csv", str(csv), "--limit", "1", out_flag, str(output)])
        == 0
    )
    doc = yaml.safe_load(output.read_text())
    assert doc["chain_id"] == 56
    assert len(doc["addresses"]) == 1
    assert doc["addresses"][0]["entity_type"] == "FUND_MM"


def test_readonly_evidence_preserves_uint256_amount_and_metadata(tmp_path):
    from simulator.storage.sqlite import upsert_transfers

    path = tmp_path / "bsc.db"
    db = connect(path, chain_id=56, chain_name="bsc")
    raw = {**transfer(), "value": str(2**256 - 1)}
    upsert_transfers(db, [transform_tx(raw, native_symbol="BNB")])
    db.close()
    script = runpy.run_path(str(ROOT / "simulator/scripts/inspect_backfill.py"), run_name="review")
    report = script["inspect_db"](path)
    assert report["metadata"]["chain_id"] == "56"
    assert report["transfers"] == 1
    example = report["samples"][0]
    digits = raw["value"]
    assert example["amount"] == digits[:-18] + "." + digits[-18:]
    assert example["explorer_url"] == f"https://bscscan.com/tx/{raw['hash']}"
    assert report["explorer_verified"] is False


def test_request_budget_exit_then_cli_resume_preserves_all_rows(cli_env, monkeypatch):
    args, _, _, seed = cli_env
    seed.write_text(yaml.safe_dump({"chain_id": 56, "addresses": [ADDRESS]}))
    rows = [transfer(i) for i in range(5)]

    def make_client(**kwargs):
        client = EtherscanClient(**kwargs)
        client._client.close()

        def handler(request):
            start = int(request.url.params["startblock"])
            page = int(request.url.params["page"])
            offset = int(request.url.params["offset"])
            available = rows if start <= 100 else []
            return httpx.Response(
                200,
                json={
                    "status": "1",
                    "message": "OK",
                    "result": available[(page - 1) * offset : page * offset],
                },
            )

        client._client = httpx.Client(transport=httpx.MockTransport(handler))
        return client

    monkeypatch.setattr(cli, "EtherscanClient", make_client)
    assert cli.main(args + ["--offset", "2", "--max-requests", "1", "--pace", "10000"]) == 2
    path = seed.parent / "sample.db"
    with sqlite3.connect(path) as db:
        assert db.execute("SELECT count(*) FROM transfers").fetchone()[0] == 2
    assert cli.main(args + ["--offset", "2", "--max-requests", "10", "--pace", "10000"]) == 0
    with sqlite3.connect(path) as db:
        assert {r[0] for r in db.execute("SELECT tx_hash FROM transfers")} == {
            r["hash"] for r in rows
        }


def test_placeholder_key_rejected_without_http_request(cli_env):
    args, clients, env, _ = cli_env
    env.write_text("ETHERSCAN_API_KEY=your_etherscan_api_key_here\n")
    with pytest.raises(SystemExit):
        cli.main(args)
    assert not clients
