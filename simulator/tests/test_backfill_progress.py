"""Resume backfill từ watermark — tiếp tục đúng block, không row trùng (không network)."""

from __future__ import annotations

from argparse import Namespace

from simulator.backfill import cli as backfill_cli
from simulator.db import connect, get_progress

ADDRESS = "0x" + "aa" * 20
LAST_BLOCK = 103  # trang cuối: block 102, 103
OFFSET = 2


class FakeEtherscan:
    """Client giả đúng ngữ nghĩa Etherscan: bản ghi có block ≥ startblock (1 bản ghi / block,
    block 0..LAST_BLOCK), sort tăng dần, tối đa ``offset`` mỗi trang."""

    def __init__(self) -> None:
        self.calls: list[int] = []

    def account_txs(self, address, start_block, end_block, page, offset) -> dict:
        self.calls.append(start_block)
        blocks = list(range(start_block, LAST_BLOCK + 1))[(page - 1) * offset : page * offset]
        if not blocks:
            return {"status": "0", "message": "No transactions found", "result": []}
        entries = [
            {
                "hash": f"0x{block:064x}",
                "blockNumber": str(block),
                "timeStamp": str(1727300000 + block * 12),
                "from": address,
                "to": "0x" + "bb" * 20,
                "value": "1000000000000000000",
            }
            for block in blocks
        ]
        return {"status": "1", "message": "OK", "result": entries}

    def token_transfers(self, address, start_block, end_block, page, offset) -> dict:
        return {"status": "0", "message": "No transactions found", "result": []}


def test_resume_continues_from_watermark(tmp_path) -> None:
    conn = connect(tmp_path / "b.db")
    client = FakeEtherscan()
    args = Namespace(start_block=0, end_block=99_999_999, offset=OFFSET)

    inserted = backfill_cli.backfill_module(client, conn, ADDRESS, "txlist", args)
    assert inserted == LAST_BLOCK + 1  # block 0..103, mỗi block 1 entry
    assert get_progress(conn, ADDRESS, "txlist") == LAST_BLOCK

    again = backfill_cli.backfill_module(client, conn, ADDRESS, "txlist", args)
    assert again == 0
    assert client.calls[-1] == LAST_BLOCK + 1  # startblock hiệu dụng = watermark + 1
    count = conn.execute("SELECT COUNT(*) AS c FROM transfers").fetchone()["c"]
    assert count == LAST_BLOCK + 1  # không trùng, không mất


def test_explicit_higher_start_block_wins(tmp_path) -> None:
    conn = connect(tmp_path / "b.db")
    client = FakeEtherscan()
    args = Namespace(start_block=0, end_block=99_999_999, offset=OFFSET)
    backfill_cli.backfill_module(client, conn, ADDRESS, "txlist", args)

    higher = Namespace(start_block=500, end_block=99_999_999, offset=OFFSET)
    backfill_cli.backfill_module(client, conn, ADDRESS, "txlist", higher)
    assert client.calls[-1] == 500  # --start-block cao hơn watermark thì dùng nó
