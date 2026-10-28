import httpx
import pytest
from conftest import BINANCE_HOT, RETAIL

from smplatform.core.pricing import PriceBook
from smplatform.core.transfer import TOKEN_CONTRACTS
from smplatform.ingestion.adapters.cursor_store import MemoryCursorStore
from smplatform.ingestion.adapters.sink import MemorySink
from smplatform.ingestion.rpc_ingester import (
    CURSOR_KEY,
    TRANSFER_TOPIC0,
    RpcClient,
    RpcConfig,
    RpcIngester,
    RpcTransportError,
    extract_transfers,
)

OTHER = "0x" + "99" * 20
USDT = TOKEN_CONTRACTS["USDT"]


def pad(address: str) -> str:
    return "0x" + "0" * 24 + address[2:]


def block(number: int, txs: list[dict] | None = None) -> dict:
    return {
        "number": hex(number),
        "timestamp": hex(1_790_000_000 + number),
        "transactions": txs or [],
    }


def eth_tx(n: int, frm: str, to: str | None, wei: int) -> dict:
    return {"hash": "0x" + f"{n:064x}", "from": frm, "to": to, "value": hex(wei)}


def usdt_log(number: int, log_index: int, frm: str, to: str, raw: int, topics: int = 3) -> dict:
    t = [TRANSFER_TOPIC0, pad(frm), pad(to)][:topics]
    if topics == 4:
        t.append(pad(OTHER))
    return {
        "address": USDT.upper().replace("0X", "0x"),
        "topics": t,
        "data": hex(raw),
        "blockNumber": hex(number),
        "transactionHash": "0x" + f"{number:064x}",
        "logIndex": hex(log_index),
    }


class FakeRpc:
    def __init__(self, blocks: dict[int, dict], logs: list[dict] | None = None) -> None:
        self.blocks = blocks
        self.logs = logs or []
        self.log_calls: list[tuple[int, int]] = []

    def get_block(self, number: int) -> dict:
        return self.blocks[number]

    def get_transfer_logs(self, a: int, b: int) -> list[dict]:
        self.log_calls.append((a, b))
        return [lg for lg in self.logs if a <= int(lg["blockNumber"], 16) <= b]


@pytest.fixture
def prices() -> PriceBook:
    book = PriceBook()
    book.add("ETH", [(1_789_000_000, 2000.0)])
    return book


def ingester(
    rpc, prices, watched=frozenset({BINANCE_HOT}), **cfg
) -> tuple[RpcIngester, MemorySink]:
    sink = MemorySink()
    config = RpcConfig(api_key="k", confirmations=2, max_blocks_per_cycle=3, start_block=0, **cfg)
    return RpcIngester(config, rpc, sink, MemoryCursorStore(), prices, set(watched) or None), sink


def test_extract_eth_uses_log_index_zero_and_filters_unwatched():
    blk = block(
        10,
        [
            eth_tx(1, RETAIL, BINANCE_HOT.upper().replace("0X", "0x"), 10**18),
            eth_tx(2, RETAIL, OTHER, 10**18),
            eth_tx(3, RETAIL, BINANCE_HOT, 0),
        ],
    )
    rows = extract_transfers(blk, [], {BINANCE_HOT})
    assert len(rows) == 1
    row = rows[0]
    assert (row["log_index"], row["token_symbol"], row["decimals"]) == (0, "ETH", 18)
    assert row["to_address"] == BINANCE_HOT and row["amount_raw"] == str(10**18)
    assert row["block_time"] == 1_790_000_010


def test_extract_erc20_log_decodes_addresses_amount_and_skips_erc721():
    logs = [
        usdt_log(10, 7, RETAIL, BINANCE_HOT, 5_000_000),
        usdt_log(10, 8, RETAIL, BINANCE_HOT, 1, topics=4),
        usdt_log(10, 9, RETAIL, OTHER, 1),
        usdt_log(11, 1, RETAIL, BINANCE_HOT, 1),
    ]
    rows = extract_transfers(block(10), logs, {BINANCE_HOT})
    assert len(rows) == 1
    row = rows[0]
    assert row["log_index"] == 7 and row["token_symbol"] == "USDT" and row["decimals"] == 6
    assert row["from_address"] == RETAIL and row["to_address"] == BINANCE_HOT
    assert row["amount_raw"] == "5000000" and row["token_address"] == USDT


def test_extract_watch_all_keeps_unwatched():
    blk = block(10, [eth_tx(1, RETAIL, OTHER, 10**18)])
    assert len(extract_transfers(blk, [], None)) == 1


def test_sync_waits_for_confirmations_and_advances_cursor(prices):
    blocks = {n: block(n, [eth_tx(n, RETAIL, BINANCE_HOT, 10**18)]) for n in range(100, 110)}
    ing, sink = ingester(FakeRpc(blocks), prices)
    ing.cursors.set(CURSOR_KEY, 99)

    totals = ing.sync_to(head=105)  # an toàn đến 103 → block 100..103

    assert totals["blocks"] == 4 and totals["valid"] == 4
    assert ing.cursors.get(CURSOR_KEY) == 103
    assert [m[0] for m in sink.messages] == ["transfers.v1"] * 4
    record = sink.messages[0][2]
    assert record["source"] == "rpc" and record["value_usd"] == 2000.0
    assert ing.sync_to(head=105)["blocks"] == 0  # không xử lý lại


def test_sync_chunks_range_by_max_blocks(prices):
    blocks = {n: block(n) for n in range(100, 110)}
    rpc = FakeRpc(blocks)
    ing, _ = ingester(rpc, prices)
    ing.cursors.set(CURSOR_KEY, 99)

    ing.sync_to(head=109)  # an toàn đến 107, chunk 3 → 3 lần getLogs

    assert rpc.log_calls == [(100, 102), (103, 105), (106, 107)]


def test_first_run_starts_at_safe_head_not_genesis(prices):
    blocks = {n: block(n) for n in range(1000, 1010)}
    ing, _ = ingester(FakeRpc(blocks), prices)

    totals = ing.sync_to(head=1005)

    assert totals["blocks"] == 1 and ing.cursors.get(CURSOR_KEY) == 1003


def test_contract_creation_goes_to_dlq_with_sender_key(prices):
    blocks = {100: block(100, [eth_tx(1, BINANCE_HOT, None, 10**18)])}
    ing, sink = ingester(FakeRpc(blocks), prices)
    ing.cursors.set(CURSOR_KEY, 99)

    totals = ing.sync_to(head=102)

    assert totals["rejected"] == 1
    assert sink.messages[0][0] == "transfers.v1.dlq" and sink.messages[0][1] == BINANCE_HOT


def test_message_key_is_watched_address(prices):
    blocks = {100: block(100, [eth_tx(1, RETAIL, BINANCE_HOT, 10**18)])}
    ing, sink = ingester(FakeRpc(blocks), prices)
    ing.cursors.set(CURSOR_KEY, 99)

    ing.sync_to(head=102)

    assert sink.messages[0][1] == BINANCE_HOT


def test_rpc_error_does_not_leak_api_key_and_retries_on_429():
    calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        if calls["n"] < 3:
            return httpx.Response(429, request=request)
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": "0x10"})

    secret = "SECRETKEY123"
    client = RpcClient(
        f"https://mainnet.infura.io/v3/{secret}",
        httpx.Client(transport=httpx.MockTransport(handler)),
    )
    assert client.block_number() == 16 and calls["n"] == 3

    def always_500(request: httpx.Request) -> httpx.Response:
        return httpx.Response(500, request=request)

    bad = RpcClient(
        f"https://mainnet.infura.io/v3/{secret}",
        httpx.Client(transport=httpx.MockTransport(always_500)),
    )
    with pytest.raises(RpcTransportError) as exc:
        bad.block_number()
    assert secret not in str(exc.value) and exc.value.__cause__ is None
    assert exc.value.__suppress_context__


def test_get_logs_splits_range_when_node_returns_too_many_results():
    ranges = []

    def handler(request: httpx.Request) -> httpx.Response:
        import json

        params = json.loads(request.content)["params"][0]
        lo, hi = int(params["fromBlock"], 16), int(params["toBlock"], 16)
        ranges.append((lo, hi))
        if hi - lo >= 2:
            body = {
                "jsonrpc": "2.0",
                "id": 1,
                "error": {"message": "query returned more than 10000 results"},
            }
        else:
            body = {
                "jsonrpc": "2.0",
                "id": 1,
                "result": [{"blockNumber": hex(n)} for n in range(lo, hi + 1)],
            }
        return httpx.Response(200, json=body, request=request)

    client = RpcClient("https://x/v3/k", httpx.Client(transport=httpx.MockTransport(handler)))
    logs = client.get_transfer_logs(100, 107)
    assert [int(r["blockNumber"], 16) for r in logs] == list(range(100, 108))
    assert ranges[0] == (100, 107)
