"""Replay offline: SQLite đã crawl → quality gate → JSON lines (gzip) giống payload Kafka.

Dùng khi chạy pipeline Spark trên laptop không có Kafka: cùng ``to_transfer`` của poller
(kiểm schema, quy đổi USD), cùng DLQ (ghi riêng ``dlq/``), chỉ khác đích là file thay vì topic.
Spark stream đọc thư mục này bằng ``SOURCE=files`` (text source đọc trực tiếp .gz).

    python -m smplatform.ingest.replay --db real.db --db real_cex.db --out /tmp/sm/in

Nhiều ``--db`` (vd crawl ví quỹ và ví sàn chạy song song, mỗi tiến trình 1 file SQLite): ATTACH rồi
UNION → một transfer quỹ→sàn có ở cả hai DB chỉ xuất hiện một lần.
"""

from __future__ import annotations

import argparse
import gzip
import json
import logging
import sqlite3
import time
from collections import Counter
from contextlib import ExitStack
from pathlib import Path

from smplatform.ingest.quality import Rejected, to_transfer
from smplatform.market import BinanceClient, PriceBook

log = logging.getLogger("replay")
CHUNK = 500_000


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--db", required=True, action="append", help="lặp lại để gộp nhiều DB")
    ap.add_argument("--out", required=True, type=Path)
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    conn = sqlite3.connect(args.db[0])
    conn.row_factory = sqlite3.Row
    for i, extra in enumerate(args.db[1:]):
        conn.execute(f"ATTACH DATABASE ? AS db{i}", (extra,))
    union = " UNION ".join(
        ["SELECT * FROM main.transfers"]
        + [f"SELECT * FROM db{i}.transfers" for i in range(len(args.db) - 1)]
    )
    lo, hi = conn.execute(f"SELECT MIN(block_time), MAX(block_time) FROM ({union})").fetchone()
    client = BinanceClient()
    prices = PriceBook.from_binance(client, lo - 86400, hi + 3600)

    for sub in ("transfers.v1", "market.v1", "dlq"):
        (args.out / sub).mkdir(parents=True, exist_ok=True)
        for old in (args.out / sub).glob("part-*"):
            old.unlink()

    started, n, part = time.monotonic(), 0, 0
    rejected: Counter = Counter()
    with ExitStack() as files:

        def part_file(i: int):
            name = args.out / "transfers.v1" / f"part-{i:04d}.json.gz"
            return files.enter_context(gzip.open(name, "wt"))

        sink = part_file(part)
        dlq = files.enter_context(gzip.open(args.out / "dlq" / "part-0000.json.gz", "wt"))
        for row in conn.execute(f"SELECT * FROM ({union}) ORDER BY block_number, log_index"):
            result = to_transfer(dict(row), prices, source="etherscan")
            if isinstance(result, Rejected):
                rejected[result.reasons[0].split(":")[0]] += 1
                dlq.write(json.dumps(result.to_record("replay")) + "\n")
                continue
            sink.write(json.dumps(result) + "\n")
            n += 1
            if n % CHUNK == 0:
                sink.close()
                part += 1
                sink = part_file(part)
                log.info("%d bản ghi (%.0f/s)", n, n / (time.monotonic() - started))

    since = lo - 7 * 86400
    market = client.price_points(since, hi + 3600) + client.funding_points(since, hi)
    market += client.open_interest_points() + client.taker_ratio_points()
    with gzip.open(args.out / "market.v1" / "part-0000.json.gz", "wt") as f:
        for p in market:
            f.write(json.dumps(p.to_record()) + "\n")
    log.info("xong: %d hợp lệ · bị loại %s · %d điểm thị trường", n, dict(rejected), len(market))


if __name__ == "__main__":
    main()
