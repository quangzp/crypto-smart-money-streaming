"""CLI loader raw → bronze (bronze v2 suy ra từ raw zone, không lọc).

Chạy (host, local — MinIO + Postgres từ ``docker-compose.dev.yml``):
    python -m smbatch.ingest.bronze_loader_cli --stream transfers_v3 \
        --raw-uri s3://lakehouse/lake/batch/raw \
        --bronze-uri s3://lakehouse/lake/batch/bronze/transfers --once

Env: ``BATCH_STREAM``, ``RAW_ZONE_URI``, ``BRONZE_URI``, ``POSTGRES_DSN``, ``MINIO_*``.
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
import time

from smbatch.envfile import load_env_file
from smbatch.ingest.bronze import storage_options_from_env
from smbatch.ingest.bronze_loader import BronzeLoader
from smbatch.ingest.rawzone import RawZone
from smbatch.lakelock import run_exclusive
from smbatch.postgres import connect

logger = logging.getLogger(__name__)


def main(argv: list[str] | None = None) -> int:
    load_env_file()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--stream", default=os.environ.get("BATCH_STREAM", "transfers_v3"))
    parser.add_argument("--raw-uri", default=os.environ.get("RAW_ZONE_URI", "data/lake/batch/raw"))
    parser.add_argument(
        "--bronze-uri", default=os.environ.get("BRONZE_URI", "data/lake/batch/bronze")
    )
    parser.add_argument("--interval", type=float, default=10.0, help="giây giữa hai lượt")
    parser.add_argument("--once", action="store_true", help="nạp hết dải đang chờ rồi thoát")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")

    loader = BronzeLoader(
        connect(), args.stream, RawZone(args.raw_uri), args.bronze_uri, storage_options_from_env()
    )

    def job() -> int:
        while True:
            stats = loader.run_once()
            print(f"[bronze-loader] {stats.as_dict()}", flush=True)
            if args.once:
                return 0
            time.sleep(args.interval)

    return run_exclusive([args.bronze_uri], job)


if __name__ == "__main__":
    sys.exit(main())
