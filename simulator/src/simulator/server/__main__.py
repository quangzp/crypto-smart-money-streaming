"""Chạy data plane và control plane trong cùng process để dùng chung một virtual clock.

Vì sao không chạy 2 process uvicorn: clock sống trong bộ nhớ của process; nếu data plane
(:8000) và control plane (:8001) là 2 process riêng thì seek/speed gọi qua :8001 KHÔNG tác
động lên đồng hồ của :8000.

Chạy:
    python -m simulator.server [--db simulator.db] [--host 0.0.0.0]
                               [--data-port 8000] [--control-port 8001] [--control-host 127.0.0.1]
Mặc định lấy từ env: SIM_DB_PATH, SIM_HOST, SIM_PORT, SIM_CONTROL_HOST, SIM_CONTROL_PORT.
"""

from __future__ import annotations

import argparse
import asyncio
import os

import uvicorn


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="python -m simulator.server")
    parser.add_argument("--db", default=None, help="đường dẫn SQLite (mặc định SIM_DB_PATH)")
    parser.add_argument("--host", default=os.environ.get("SIM_HOST", "0.0.0.0"))
    parser.add_argument("--data-port", type=int, default=int(os.environ.get("SIM_PORT", "8000")))
    parser.add_argument("--control-host", default=os.environ.get("SIM_CONTROL_HOST", "127.0.0.1"))
    parser.add_argument(
        "--control-port", type=int, default=int(os.environ.get("SIM_CONTROL_PORT", "8001"))
    )
    return parser.parse_args(argv)


async def serve(args: argparse.Namespace) -> None:
    # import sau khi đặt SIM_DB_PATH: app.py dựng state (mở SQLite) lúc import
    from simulator.server.app import control_app, data_app

    servers = [
        uvicorn.Server(uvicorn.Config(app, host=host, port=port, log_level="warning"))
        for app, host, port in (
            (data_app, args.host, args.data_port),
            (control_app, args.control_host, args.control_port),
        )
    ]
    await asyncio.gather(*(s.serve() for s in servers))


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    if args.db:
        os.environ["SIM_DB_PATH"] = args.db
    asyncio.run(serve(args))


if __name__ == "__main__":
    main()
