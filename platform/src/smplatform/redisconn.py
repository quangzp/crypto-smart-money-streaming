"""Kết nối Redis qua Sentinel (cluster) hoặc URL trực tiếp (dev).

Trên cluster Redis chạy 1 master + 2 replica + Sentinel: Service ``redis`` trỏ tới MỌI pod (cả
replica
chỉ-đọc) → ghi qua đó có thể rơi vào replica và lỗi ``READONLY``. Client phải hỏi Sentinel địa chỉ
master hiện tại (``master_for``) — khi failover, Sentinel trả master mới, client tự kết nối lại.

Biến môi trường: ``REDIS_SENTINEL=redis:26379`` + ``REDIS_MASTER=mymaster`` + ``REDIS_PASSWORD``
hoặc ``REDIS_URL=redis://localhost:6379/0`` (dev).
"""

from __future__ import annotations

import os


def connect(url: str = ""):
    import redis  # lazy

    sentinel = os.environ.get("REDIS_SENTINEL", "")
    password = os.environ.get("REDIS_PASSWORD") or None
    if sentinel:
        from redis.sentinel import Sentinel

        hosts = [(h.split(":")[0], int(h.split(":")[1])) for h in sentinel.split(",")]
        s = Sentinel(
            hosts, socket_timeout=0.5, password=password, sentinel_kwargs={"password": password}
        )
        return s.master_for(
            os.environ.get("REDIS_MASTER", "mymaster"),
            socket_timeout=0.5,
            password=password,
            decode_responses=True,
        )
    url = url or os.environ.get("REDIS_URL", "")
    return redis.Redis.from_url(url, socket_timeout=0.5, decode_responses=True) if url else None


def configured() -> bool:
    return bool(os.environ.get("REDIS_SENTINEL") or os.environ.get("REDIS_URL"))
