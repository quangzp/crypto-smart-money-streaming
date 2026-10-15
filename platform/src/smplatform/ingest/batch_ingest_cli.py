"""CLI Batch ingest — đường chính xác (T3.0b).

Chạy (host, local — MinIO + Postgres từ ``docker-compose.dev.yml``):
    python -m smplatform.ingest.batch_ingest_cli --start-block 26181379 --once

Cấu hình qua CLI hoặc env (12-factor): ``API_BASE_URL``, ``BATCH_CONFIRMATIONS`` (N, mặc
định 2), ``BATCH_RANGE_BLOCKS`` (kích thước dải, mặc định 1000), ``BATCH_STREAM`` (tên
luồng con trỏ), ``BATCH_START_BLOCK`` (chỉ dùng lần đầu — sau đó con trỏ nằm trong
Postgres), ``BATCH_LEASE_SECONDS``, ``BRONZE_URI``, ``RAW_ZONE_URI``, ``POSTGRES_DSN``,
``MINIO_*``, ``INGEST_METRICS_PORT``, ``PRICE_SOURCE``.
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
import time

from smplatform.ingest.api import DataApiClient
from smplatform.ingest.batch_ingest import BatchIngestWorker
from smplatform.ingest.metrics import IngestMetrics, start_metrics_server
from smplatform.ingest.prices import PriceTable, fetch_daily_prices
from smplatform.ingest.ranges import PostgresRangeStore
from smplatform.ingest.rawzone import RawZone
from smplatform.postgres import connect

logger = logging.getLogger(__name__)

DEFAULT_STREAM = "transfers_v3"


def _env_int(name: str, default: int) -> int:
    return int(os.environ.get(name, default))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--api-base-url", default=os.environ.get("API_BASE_URL", "http://localhost:8000")
    )
    parser.add_argument("--bronze-uri", default=os.environ.get("BRONZE_URI", "data/bronze"))
    parser.add_argument("--raw-uri", default=os.environ.get("RAW_ZONE_URI", "data/raw"))
    parser.add_argument(
        "--start-block",
        type=int,
        default=int(os.environ["BATCH_START_BLOCK"])
        if os.environ.get("BATCH_START_BLOCK")
        else None,
        help="block đầu tiên (chỉ lần chạy đầu — sau đó lấy từ Postgres)",
    )
    parser.add_argument(
        "--confirmations",
        type=int,
        default=_env_int("BATCH_CONFIRMATIONS", 2),
        help="N: đọc tới head − N",
    )
    parser.add_argument(
        "--stream",
        default=os.environ.get("BATCH_STREAM", DEFAULT_STREAM),
        help="tên luồng con trỏ trong Postgres (mỗi luồng có start_block và dải riêng)",
    )
    parser.add_argument("--range-blocks", type=int, default=_env_int("BATCH_RANGE_BLOCKS", 1000))
    parser.add_argument("--lease-seconds", type=float, default=_env_int("BATCH_LEASE_SECONDS", 300))
    parser.add_argument("--page-limit", type=int, default=5000)
    parser.add_argument(
        "--prices",
        choices=("binance", "none"),
        default=os.environ.get("PRICE_SOURCE", "binance"),
        help="'none' → mọi giá 0 (chỉ dùng cho dev offline)",
    )
    parser.add_argument("--price-days", type=int, default=90)
    parser.add_argument("--interval", type=float, default=5.0, help="giây giữa hai lượt")
    parser.add_argument("--once", action="store_true", help="chạy tới hết việc rồi thoát")
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")

    metrics = IngestMetrics()
    port = os.environ.get("INGEST_METRICS_PORT")
    if port:
        start_metrics_server(int(port), metrics)
        logger.info("metrics trên :%s", port)

    conn = connect()
    start_block = args.start_block
    if start_block is None:
        with conn.cursor() as cur:
            cur.execute("SELECT to_regclass('ingest_streams') AS t")
            known = cur.fetchone()["t"] is not None
            if known:
                cur.execute(
                    "SELECT start_block FROM ingest_streams WHERE stream = %s", (args.stream,)
                )
                row = cur.fetchone()
                start_block = int(row["start_block"]) if row else None
        conn.commit()
    if start_block is None:
        parser.error("--start-block (hoặc BATCH_START_BLOCK) bắt buộc ở lần chạy đầu tiên")

    store = PostgresRangeStore(
        conn,
        args.stream,
        start_block=start_block,
        range_blocks=args.range_blocks,
        lease_seconds=args.lease_seconds,
    )
    prices = fetch_daily_prices(days=args.price_days) if args.prices == "binance" else PriceTable()
    worker = BatchIngestWorker(
        api=DataApiClient(base_url=args.api_base_url, page_size=args.page_limit),
        store=store,
        prices=prices,
        raw_zone=RawZone(args.raw_uri),
        bronze_uri=args.bronze_uri,
        confirmations=args.confirmations,
        metrics=metrics,
        page_limit=args.page_limit,
    )
    while True:
        try:
            stats = worker.run_once()
        except Exception as exc:  # noqa: BLE001 — nguồn ngoài lỗi: log, chờ, thử lại
            metrics.observe_api_error(type(exc).__name__)
            logger.warning("lượt lỗi (%s: %s)", type(exc).__name__, exc)
            if args.once:
                raise
            time.sleep(args.interval)
            continue
        logger.info("lượt xong: %s | chốt tới %s", stats.as_dict(), store.committed_through())
        if args.once:
            return 0
        time.sleep(args.interval)


if __name__ == "__main__":
    sys.exit(main())
