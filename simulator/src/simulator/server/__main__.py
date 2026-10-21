"""Chạy data plane và control plane trong cùng process để dùng chung một virtual clock."""

from __future__ import annotations

import asyncio
import os

import uvicorn

from simulator.server.app import control_app, data_app


async def serve() -> None:
    servers = [
        uvicorn.Server(uvicorn.Config(app, host=host, port=port, log_level="warning"))
        for app, host, port in (
            (
                data_app,
                os.environ.get("SIM_HOST", "0.0.0.0"),
                int(os.environ.get("SIM_PORT", "8000")),
            ),
            (control_app, "127.0.0.1", int(os.environ.get("SIM_CONTROL_PORT", "8001"))),
        )
    ]
    await asyncio.gather(*(s.serve() for s in servers))


if __name__ == "__main__":
    asyncio.run(serve())
