"""Chạy Metrics API.

python -m smplatform.serve --demo simulator/simulator.db [--offline] [--port 8080]
python -m smplatform.serve                     # chế độ cluster (Cassandra + Redis từ env)
"""

from __future__ import annotations

import argparse
import logging

import uvicorn


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--demo", metavar="SQLITE", help="đường dẫn simulator.db → chế độ demo (RAM)"
    )
    parser.add_argument("--lake", metavar="DIR", help="thư mục lakehouse (gold do Spark tính)")
    parser.add_argument("--offline", action="store_true", help="demo không gọi Binance/CoinGecko")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8080)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")

    if args.lake:
        from smplatform.labels import load_registry
        from smplatform.market import CoinGeckoClient
        from smplatform.serve.api import create_app
        from smplatform.serve.lake import load as load_lake
        from smplatform.serve.service import MetricsService

        repo, _stats = load_lake(args.lake)
        overview = None if args.offline else CoinGeckoClient().overview
        app = create_app(
            MetricsService(repo, load_registry(), overview), mode="demo", data_source="etherscan"
        )
        uvicorn.run(app, host=args.host, port=args.port)
    elif args.demo:
        from smplatform.labels import load_registry
        from smplatform.market import CoinGeckoClient
        from smplatform.serve.api import create_app
        from smplatform.serve.demo import load
        from smplatform.serve.service import MetricsService

        labels = load_registry()
        repo, stats = load(args.demo, labels, offline=args.offline)
        overview = None if args.offline else CoinGeckoClient().overview
        app = create_app(
            MetricsService(repo, labels, overview), mode="demo", data_source=stats["data_source"]
        )
        uvicorn.run(app, host=args.host, port=args.port)
    else:
        uvicorn.run(
            "smplatform.serve.api:app_from_env", factory=True, host=args.host, port=args.port
        )


if __name__ == "__main__":
    main()
