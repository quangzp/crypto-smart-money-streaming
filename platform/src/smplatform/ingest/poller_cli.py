"""CLI Poller Ingestion — Bài 2 (T2.1).

Chạy (host/dev, dry-run không Kafka):
    python -m smplatform.ingest.poller_cli --once --addresses config/seed_addresses.yaml

Trong cluster (Deployment): env `API_BASE_URL=http://host.k3d.internal:8000`,
`KAFKA_BOOTSTRAP=kafka:9092`, `MINIO_ENDPOINT=...`, `BRONZE_URI=s3://bronze/transfers`.
Không đặt `KAFKA_BOOTSTRAP` → LoggingSink (dry-run).
"""

from __future__ import annotations

import argparse
import logging
import os
import sys

from smplatform.ingest.api import DataApiClient
from smplatform.ingest.metrics import PollerMetrics, start_metrics_server
from smplatform.ingest.poller import Poller, load_addresses, run_forever
from smplatform.ingest.prices import PriceTable, fetch_daily_prices
from smplatform.ingest.rawzone import RawZone
from smplatform.ingest.sink import sinks_from_env
from smplatform.ingest.state import connect

logger = logging.getLogger(__name__)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--addresses", type=str, default="config/seed_addresses.yaml")
    parser.add_argument(
        "--state-db", default=os.environ.get("POLLER_STATE_DB", "data/poller_state.db")
    )
    parser.add_argument("--bronze-uri", default=os.environ.get("BRONZE_URI", "data/bronze"))
    parser.add_argument("--raw-dir", default=os.environ.get("RAW_ZONE_DIR", "data/raw"))
    parser.add_argument(
        "--api-base-url", default=os.environ.get("API_BASE_URL", "http://localhost:8000")
    )
    parser.add_argument(
        "--prices",
        choices=("coingecko", "none"),
        default=os.environ.get("PRICE_SOURCE", "coingecko"),
        help="'none' → mọi giá 0 (chỉ dùng cho dev offline)",
    )
    parser.add_argument("--price-days", type=int, default=90)
    parser.add_argument("--page-size", type=int, default=500)
    parser.add_argument("--interval", type=float, default=2.0)
    parser.add_argument("--once", action="store_true", help="1 pass rồi thoát (test/CI)")
    parser.add_argument("--reset-state", action="store_true", help="xoá watermark trước khi chạy")
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")

    metrics: PollerMetrics | None = None
    metrics_port = os.environ.get("POLLER_METRICS_PORT")
    if metrics_port:
        metrics = PollerMetrics()
        start_metrics_server(int(metrics_port), metrics)
        logger.info("metrics trên :%s", metrics_port)

    addresses = load_addresses(args.addresses)
    if args.reset_state and os.path.exists(args.state_db):
        os.remove(args.state_db)

    if args.prices == "coingecko":
        prices = fetch_daily_prices(days=args.price_days)
    else:
        prices = PriceTable()

    sink, dlq = sinks_from_env()
    poller = Poller(
        api=DataApiClient(base_url=args.api_base_url, page_size=args.page_size),
        addresses=addresses,
        sink=sink,
        dlq=dlq,
        prices=prices,
        state_conn=connect(args.state_db),
        raw_zone=RawZone(args.raw_dir),
        bronze_uri=args.bronze_uri,
        metrics=metrics,
    )
    run_forever(poller, interval_sec=args.interval, once=args.once, metrics=metrics)
    return 0


if __name__ == "__main__":
    sys.exit(main())
