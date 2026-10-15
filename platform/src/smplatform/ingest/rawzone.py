"""Raw zone — lưu response Data API thô (gzip JSON) trước khi qua gate.

Mục đích: reprocess khi transform/gate đổi mà không phụ thuộc nguồn; audit
(mỗi file = 1 lần fetch). Root là thư mục local (dev/test) hoặc ``s3://raw`` (MinIO,
cấu hình bằng cùng biến ``MINIO_*`` với bronze).

Layout batch ingest (T3.0b, deterministic — fetch lại cùng trang ghi đè cùng file,
nên chạy lại một dải không sinh file thừa):
    ``{root}/transfers_v3/{from_block}-{to_block}/page-{n:05d}.json.gz``

Layout cũ của poller (``save``, sẽ gỡ cùng poller):
    ``{root}/{date}/{address}/{from_block}-{seq}.json.gz``
"""

from __future__ import annotations

import gzip
import json
import os
import time
from collections.abc import Mapping
from datetime import UTC, datetime
from pathlib import Path

from pyarrow import fs as pafs

DEFAULT_ROOT = os.environ.get("RAW_ZONE_DIR", "data/raw")


def _s3_filesystem(env: Mapping[str, str] | None = None) -> pafs.S3FileSystem:
    environ = os.environ if env is None else env
    endpoint = environ.get("MINIO_ENDPOINT")
    allow_http = environ.get("MINIO_ALLOW_HTTP", "true").lower() == "true"
    kwargs: dict = {
        "access_key": environ.get("MINIO_ROOT_USER", "minioadmin"),
        "secret_key": environ.get("MINIO_ROOT_PASSWORD", "minioadmin"),
        "region": environ.get("AWS_REGION", "us-east-1"),
    }
    if endpoint:
        # MINIO_ENDPOINT có thể kèm scheme (http://localhost:9000) — pyarrow chỉ nhận host:port
        kwargs["endpoint_override"] = endpoint.split("://", 1)[-1]
        kwargs["scheme"] = "http" if allow_http else "https"
    return pafs.S3FileSystem(**kwargs)


class RawZone:
    def __init__(self, root: str | Path = DEFAULT_ROOT) -> None:
        self.root = str(root).rstrip("/\\")
        self._s3 = self.root.startswith("s3://")
        self._fs = _s3_filesystem() if self._s3 else None
        self._base = self.root[len("s3://") :] if self._s3 else self.root

    # --- batch ingest (v3) ---

    def page_path(self, from_block: int, to_block: int, page: int) -> str:
        return (
            f"{self._base}/transfers_v3/{int(from_block)}-{int(to_block)}/page-{page:05d}.json.gz"
        )

    def save_page(self, response: dict, from_block: int, to_block: int, page: int) -> str:
        """Ghi một trang response gốc; ghi đè nếu đã có (idempotent). Trả về đường dẫn."""
        data = gzip.compress(json.dumps(response, separators=(",", ":")).encode("utf-8"), 6)
        path = self.page_path(from_block, to_block, page)
        if self._fs is not None:
            with self._fs.open_output_stream(path) as out:
                out.write(data)
        else:
            Path(path).parent.mkdir(parents=True, exist_ok=True)
            Path(path).write_bytes(data)
        return path

    def read_page(self, path: str) -> dict:
        if self._fs is not None:
            with self._fs.open_input_stream(path) as src:
                data = src.read()
        else:
            data = Path(path).read_bytes()
        return json.loads(gzip.decompress(data).decode("utf-8"))

    def list_pages(self, from_block: int, to_block: int) -> list[str]:
        prefix = f"{self._base}/transfers_v3/{int(from_block)}-{int(to_block)}"
        if self._fs is not None:
            selector = pafs.FileSelector(prefix, allow_not_found=True)
            return sorted(info.path for info in self._fs.get_file_info(selector))
        return sorted(str(path) for path in Path(prefix).glob("page-*.json.gz"))

    # --- poller cũ (v1) — gỡ cùng poller ---

    def save(self, response: dict, address: str) -> Path:
        now = int(time.time())
        date = datetime.fromtimestamp(now, tz=UTC).date().isoformat()
        directory = Path(self._base) / date / address
        directory.mkdir(parents=True, exist_ok=True)
        seq = len(list(directory.glob("*.json.gz")))
        # from_block lay tu response Data API (nguon ngoai khong tin tuong theo
        # boundary contract) — ep int de path chi co the chua so, chan traversal
        from_block = int(response.get("from_block", 0))
        path = directory / f"{from_block}-{seq}.json.gz"
        with gzip.open(path, "wt", encoding="utf-8", compresslevel=6) as fh:
            json.dump(response, fh, separators=(",", ":"))
        return path
