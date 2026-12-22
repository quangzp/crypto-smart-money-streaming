from __future__ import annotations

import os


def connect(url: str = "", *, fail_fast: bool = False):
    """``fail_fast``: lỗi là báo ngay, không thử lại; dùng khi bên gọi có đường dự phòng."""
    import redis
    from redis.backoff import NoBackoff
    from redis.retry import Retry

    extra = {"retry": Retry(NoBackoff(), 0)} if fail_fast else {}

    sentinel = os.environ.get("REDIS_SENTINEL", "")
    password = os.environ.get("REDIS_PASSWORD") or None
    if sentinel:
        from redis.sentinel import Sentinel

        hosts = [(h.split(":")[0], int(h.split(":")[1])) for h in sentinel.split(",")]
        s = Sentinel(
            hosts,
            socket_timeout=0.5,
            password=password,
            sentinel_kwargs={"password": password, "socket_timeout": 0.5, **extra},
        )
        return s.master_for(
            os.environ.get("REDIS_MASTER", "mymaster"),
            socket_timeout=0.5,
            password=password,
            decode_responses=True,
            **extra,
        )
    url = url or os.environ.get("REDIS_URL", "")
    if not url:
        return None
    return redis.Redis.from_url(url, socket_timeout=0.5, decode_responses=True, **extra)


def configured() -> bool:
    return bool(os.environ.get("REDIS_SENTINEL") or os.environ.get("REDIS_URL"))
