"""Metrics API (FastAPI) — phục vụ frontend kiểu CryptoQuant cho ETH.

Chạy nhiều replica sau một K8s Service (cân bằng tải, HPA theo CPU); đọc Cassandra qua
Repository, cache kết quả nóng ở Redis (TTL ngắn) để 3 replica không cùng dội Cassandra.
Frontend (build tĩnh) được phục vụ cùng origin tại ``/``.
"""

from __future__ import annotations

import json
import os
import time
from collections.abc import Callable
from pathlib import Path

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi import Path as PathParam
from fastapi.responses import FileResponse, JSONResponse, Response
from fastapi.staticfiles import StaticFiles

from smplatform.labels import LabelRegistry
from smplatform.metrics.catalog import BY_ID, METRICS
from smplatform.serve.service import RANGES, MetricsService

ADDRESS = r"^0x[0-9a-fA-F]{40}$"

try:  # metric đăng ký 1 lần / process (create_app có thể gọi nhiều lần trong test)
    from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest

    req_latency = Histogram("api_request_seconds", "Độ trễ request", ["route"])
    req_errors = Counter("api_errors_total", "Lỗi request", ["route"])
except ImportError:  # pragma: no cover
    req_latency = req_errors = None


class Cache:
    """TTL cache 2 tầng: Redis (dùng chung giữa replica) nếu có, không thì dict trong process."""

    def __init__(self, use_redis: bool = False, ttl: int = 30) -> None:
        self.ttl = ttl
        self._local: dict[str, tuple[float, str]] = {}
        self._redis = None
        if use_redis:
            from smplatform.redisconn import connect

            self._redis = connect()  # Sentinel → luôn ghi vào master hiện tại
        self.hits = self.misses = 0

    def get_or_set(self, key: str, fn: Callable[[], object], ttl: int | None = None) -> object:
        ttl = ttl or self.ttl
        raw = None
        try:
            raw = self._redis.get(key) if self._redis else None
        except Exception:  # Redis chết → bỏ qua cache, không làm hỏng request
            raw = None
        if raw is None:
            entry = self._local.get(key)
            raw = entry[1] if entry and entry[0] > time.monotonic() else None
        if raw is not None:
            self.hits += 1
            return json.loads(raw)
        self.misses += 1
        value = fn()
        raw = json.dumps(value, default=str)
        self._local[key] = (time.monotonic() + ttl, raw)
        try:
            if self._redis:
                self._redis.setex(key, ttl, raw)
        except Exception:
            pass
        return value


def create_app(
    service: MetricsService,
    cache: Cache | None = None,
    web_dir: str | None = None,
    mode: str = "cluster",
    data_source: str = "etherscan",
) -> FastAPI:
    """``mode``: ``cluster`` (Cassandra) | ``demo`` (chạy local, không cluster).
    ``data_source``: ``etherscan`` (crawl thật) | ``synthetic`` (simulator sinh) | ``mixed``.
    """
    app = FastAPI(title="SmartMoney Quant API", version="1.0")
    cache = cache or Cache()

    @app.middleware("http")
    async def metrics_mw(request: Request, call_next):
        route = request.url.path.split("/0x")[0]
        started = time.perf_counter()
        response = await call_next(request)
        if req_latency is not None and request.url.path.startswith("/api"):
            req_latency.labels(route).observe(time.perf_counter() - started)
            if response.status_code >= 500:
                req_errors.labels(route).inc()
        return response

    @app.get("/api/v1/health")
    def health() -> dict:
        return {
            "status": "ok",
            "mode": mode,
            "data_source": data_source,
            "as_of": service.as_of(),
            "cache": {"hits": cache.hits, "misses": cache.misses},
        }

    @app.get("/metrics")
    def prometheus() -> Response:
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    @app.get("/api/v1/catalog")
    def catalog() -> list[dict]:
        return [m.to_dict() for m in METRICS]

    @app.get("/api/v1/assets/eth/overview")
    def overview() -> object:
        return cache.get_or_set("overview", service.overview, ttl=30)

    @app.get("/api/v1/assets/eth/summary")
    def summary() -> object:
        return cache.get_or_set("summary", service.summary, ttl=60)

    @app.get("/api/v1/assets/eth/metrics/{metric_id}")
    def metric(
        metric_id: str,
        entity: str = "all",
        interval: str = Query("1d", pattern="^(1h|1d)$"),
        range: str = Query("90d", pattern="^(" + "|".join(RANGES) + ")$"),  # noqa: A002
        price: bool = True,
    ) -> object:
        if metric_id not in BY_ID:
            raise HTTPException(404, f"không có chỉ số '{metric_id}'")
        key = f"metric:{metric_id}:{entity}:{interval}:{range}:{price}"
        return cache.get_or_set(
            key, lambda: service.metric_chart(metric_id, entity, interval, range, price)
        )

    @app.get("/api/v1/assets/eth/exchanges")
    def exchanges() -> object:
        return cache.get_or_set("exchanges", service.exchanges, ttl=60)

    @app.get("/api/v1/assets/eth/funds")
    def funds(
        window: str = Query("7d", pattern="^(24h|7d|30d|90d)$"),
        funds: str = Query(
            "", max_length=2000, description="lọc: danh sách quỹ, phân tách bằng dấu phẩy"
        ),
    ) -> object:
        selected = sorted({f.strip() for f in funds.split(",") if f.strip()})
        key = f"funds:{window}:{','.join(selected)}"
        return cache.get_or_set(key, lambda: service.funds(window, selected or None), ttl=60)

    @app.get("/api/v1/whales")
    def whales(
        type: str = Query("", pattern="^(|CEX|FUND_MM|OTHER|UNKNOWN)$"),  # noqa: A002
        limit: int = Query(50, ge=1, le=200),
    ) -> object:
        return cache.get_or_set(
            f"whales:{type}:{limit}", lambda: service.whales(type or None, limit), ttl=60
        )

    @app.get("/api/v1/alerts")
    def alerts(limit: int = Query(50, ge=1, le=500), before: int | None = None) -> object:
        return cache.get_or_set(
            f"alerts:{limit}:{before}", lambda: service.alerts(limit, before), ttl=15
        )

    @app.get("/api/v1/wallets/{address}")
    def wallet(address: str = PathParam(..., pattern=ADDRESS)) -> object:
        return cache.get_or_set(
            f"wallet:{address.lower()}", lambda: service.wallet(address), ttl=30
        )

    @app.get("/api/v1/search")
    def search(q: str = Query(..., min_length=2, max_length=64)) -> list[dict]:
        return service.search(q)

    @app.exception_handler(Exception)
    async def unhandled(_request: Request, exc: Exception) -> JSONResponse:
        return JSONResponse(
            {"error": type(exc).__name__, "detail": str(exc)[:300]}, status_code=500
        )

    # ---- frontend tĩnh (SPA): route lạ → index.html để react-router xử lý ----
    web = Path(
        web_dir or os.environ.get("WEB_DIR", Path(__file__).resolve().parents[3] / "web" / "dist")
    )
    if (web / "index.html").exists():
        app.mount("/assets", StaticFiles(directory=web / "assets"), name="assets")

        @app.get("/{path:path}", include_in_schema=False)
        def spa(path: str) -> FileResponse:
            target = (web / path).resolve()
            if path and target.is_file() and target.is_relative_to(web.resolve()):
                return FileResponse(target)
            # index.html trỏ tới bundle có hash → không cache, build mới có hiệu lực ngay
            return FileResponse(web / "index.html", headers={"Cache-Control": "no-cache"})

    return app


def app_from_env() -> FastAPI:
    """Entry cho uvicorn ở chế độ cluster: ``uvicorn smplatform.serve.api:app_from_env
    --factory``.
    """
    from smplatform.labels import load_registry
    from smplatform.market import CoinGeckoClient
    from smplatform.serve.repository import CassandraRepository

    repo = CassandraRepository(
        os.environ.get("CASSANDRA_HOSTS", "cassandra").split(","),
        os.environ.get("CASSANDRA_KEYSPACE", "smart_money"),
        os.environ.get("CASSANDRA_USER", "cassandra"),
        os.environ.get("CASSANDRA_PASSWORD", ""),
    )
    labels: LabelRegistry = load_registry()  # LABELS_PATH trong container
    service = MetricsService(repo, labels, CoinGeckoClient().overview)
    from smplatform.redisconn import configured

    return create_app(service, Cache(use_redis=configured()))
