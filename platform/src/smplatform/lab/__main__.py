"""Điểm khởi chạy dịch vụ ``smplatform.lab`` (uvicorn 0.0.0.0:8080, 1 worker)."""

from __future__ import annotations

import logging
import os

import uvicorn

from smplatform.lab.app import create_app
from smplatform.lab.clients import Clients
from smplatform.lab.runner import LabRunner

log = logging.getLogger("lab")


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    password = os.environ.get("LAB_PASSWORD", "")
    if not password:
        raise SystemExit("Thiếu LAB_PASSWORD trong môi trường")

    clients = Clients.from_env()
    try:
        clients.proxy.reset()
        log.info("Đã đặt lại faultproxy khi khởi động")
    except Exception as exc:
        log.warning("Không đặt lại được faultproxy khi khởi động (%s) — tiếp tục", exc)

    runner = LabRunner(clients)
    app = create_app(runner, password)
    uvicorn.run(app, host="0.0.0.0", port=8080, workers=1)


if __name__ == "__main__":
    main()
