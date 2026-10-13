"""Raw zone — lưu response Data API thô (gzip JSON) trước khi qua gate.

Mục đích: reprocess khi transform/gate đổi mà không phụ thuộc nguồn; audit
"T2.1 không violate rate limit" (mỗi file = 1 lần fetch).
Layout: ``{root}/{date}/{address}/{from_block}-{seq}.json.gz``.
"""

from __future__ import annotations

import gzip
import json
import os
import time
from datetime import UTC, datetime
from pathlib import Path

DEFAULT_ROOT = os.environ.get("RAW_ZONE_DIR", "data/raw")


class RawZone:
    def __init__(self, root: str | Path = DEFAULT_ROOT) -> None:
        self.root = Path(root)

    def save(self, response: dict, address: str) -> Path:
        now = int(time.time())
        date = datetime.fromtimestamp(now, tz=UTC).date().isoformat()
        directory = self.root / date / address
        directory.mkdir(parents=True, exist_ok=True)
        seq = len(list(directory.glob("*.json.gz")))
        # from_block lay tu response Data API (nguon ngoai khong tin tuong theo
        # boundary contract) — ep int de path chi co the chua so, chan traversal
        from_block = int(response.get("from_block", 0))
        path = directory / f"{from_block}-{seq}.json.gz"
        with gzip.open(path, "wt", encoding="utf-8", compresslevel=6) as fh:
            json.dump(response, fh, separators=(",", ":"))
        return path
