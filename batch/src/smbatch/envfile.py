"""Nạp ``.env`` (dạng ``KEY=value``) vào ``os.environ`` cho các CLI của luồng Batching.

Tìm ``.env`` từ thư mục hiện tại đi ngược lên (chạy từ gốc repo hay từ ``batch/`` đều thấy
``.env`` ở gốc repo). Biến đã có trong môi trường (shell, compose) **được ưu tiên**, không bị
ghi đè — giống ``scripts/local-streaming.sh``. Không thấy file → không làm gì (container
``spark-job`` nhận biến từ compose).

Chỉ gọi từ ``main()`` của CLI, không gọi lúc import package: test không được tự kéo cấu hình
lưu trữ thật (ví dụ key R2) từ ``.env`` của máy.
"""

from __future__ import annotations

import os
from collections.abc import Mapping, MutableMapping
from pathlib import Path

_LOCAL_HOSTS = ("localhost", "127.0.0.1")


def minio_endpoint(environ: Mapping[str, str] | None = None) -> str | None:
    """``MINIO_ENDPOINT`` (MinIO / Cloudflare R2 / S3); None → dùng filesystem local.

    Trong container (compose đặt ``MINIO_LOCALHOST_ALIAS=minio:9000``) endpoint trỏ
    ``localhost``/``127.0.0.1`` — giá trị dành cho host — được đổi sang alias, giữ scheme.
    """
    env = os.environ if environ is None else environ
    endpoint = env.get("MINIO_ENDPOINT") or None
    alias = env.get("MINIO_LOCALHOST_ALIAS")
    if not endpoint or not alias:
        return endpoint
    scheme, sep, rest = endpoint.partition("://")
    if not sep:
        scheme, rest = "", endpoint
    host = rest.split("/", 1)[0].rsplit(":", 1)[0]
    if host not in _LOCAL_HOSTS:
        return endpoint
    return f"{scheme}://{alias}" if scheme else alias


def find_env_file(start: Path | None = None, name: str = ".env") -> Path | None:
    """File ``name`` gần nhất từ ``start`` (mặc định cwd) đi ngược lên gốc ổ đĩa."""
    here = (start or Path.cwd()).resolve()
    for folder in (here, *here.parents):
        candidate = folder / name
        if candidate.is_file():
            return candidate
    return None


def parse_env(text: str) -> dict[str, str]:
    """Đọc các dòng ``KEY=value``.

    Bỏ dòng trống, dòng ``#``, tiền tố ``export ``, dấu nháy bao quanh giá trị.
    """
    values: dict[str, str] = {}
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        if line.startswith("export "):
            line = line[len("export ") :].lstrip()
        key, value = line.split("=", 1)
        key, value = key.strip(), value.strip()
        if not key.isidentifier():
            continue
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
            value = value[1:-1]
        elif " #" in value:
            value = value.split(" #", 1)[0].rstrip()
        values[key] = value
    return values


def load_env_file(
    path: Path | None = None, environ: MutableMapping[str, str] | None = None
) -> Path | None:
    """Nạp ``.env`` vào ``environ`` (mặc định ``os.environ``) mà không ghi đè biến sẵn có.

    ``SMBATCH_ENV_FILE`` chỉ định file khác; đặt rỗng để tắt hẳn (test dùng cách này).
    Trả về đường dẫn đã nạp (None nếu không nạp gì).
    """
    env = os.environ if environ is None else environ
    if path is None:
        if "SMBATCH_ENV_FILE" in env:
            override = env["SMBATCH_ENV_FILE"]
            path = Path(override) if override else None
        else:
            path = find_env_file()
    if path is None or not path.is_file():
        return None
    for key, value in parse_env(path.read_text(encoding="utf-8-sig")).items():
        env.setdefault(key, value)
    return path
