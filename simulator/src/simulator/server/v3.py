"""Data API v3 — logic thuần của ``GET /v3/transfers`` (boundary-contract §2.2, §3, §5.2).

Tách khỏi FastAPI để test riêng:

- ``Geometry``: block ảo ↔ (replay epoch, block vật lý). Bản ghi phục vụ ở epoch
  ``e``: ``block_number = p + e·L``, ``block_time = gốc + e·T``, ``tx_hash`` băm lại
  khi ``e > 0`` ⇒ mỗi vòng loop là event mới, cùng ``v`` luôn ra cùng bản ghi.
- Sort theo khóa tổng **đã phục vụ** ``(block_number, log_index, tx_hash)``. tx_hash
  băm không sort được bằng SQL ⇒ đọc trọn từng block vật lý rồi sort trong Python.
- Cursor opaque (base64url JSON) = khóa tổng của bản ghi cuối + cặp ``from/to`` đã
  sinh ra nó; exclusive ⇒ không trùng, không kẹt khi 1 block > ``limit``.
"""

from __future__ import annotations

import base64
import hashlib
import json
from collections.abc import Callable
from dataclasses import dataclass

SECONDS_PER_BLOCK = 12

Key = tuple[int, int, str]
FetchBlocks = Callable[[int, int, int], list[dict]]


class CursorError(ValueError):
    """Cursor hỏng hoặc không khớp cặp from/to ⇒ 422."""


@dataclass(frozen=True)
class Geometry:
    min_block: int
    max_block: int
    span_seconds: int  # T = block_time(max) − block_time(min) + 12

    @property
    def length(self) -> int:
        return max(1, self.max_block - self.min_block + 1)

    def epoch(self, block: int) -> int:
        return max(0, (block - self.min_block) // self.length)

    def physical(self, block: int) -> int:
        return self.min_block + (block - self.min_block) % self.length

    def virtual(self, physical_block: int, epoch: int) -> int:
        return physical_block + epoch * self.length

    def segments(self, from_block: int, to_block: int) -> list[tuple[int, int, int]]:
        """``[from, to]`` ảo → danh sách ``(epoch, p_from, p_to)`` vật lý, tăng dần."""
        start = max(from_block, self.min_block)
        result: list[tuple[int, int, int]] = []
        while start <= to_block:
            epoch = self.epoch(start)
            epoch_last = self.min_block + (epoch + 1) * self.length - 1
            end = min(to_block, epoch_last)
            result.append((epoch, self.physical(start), self.physical(end)))
            start = end + 1
        return result


def epoch_tx_hash(tx_hash: str, epoch: int) -> str:
    if epoch == 0:
        return tx_hash
    return "0x" + hashlib.sha256(f"{tx_hash}:{epoch}".encode()).hexdigest()


def serve_row(row: dict, epoch: int, geometry: Geometry) -> dict:
    served = dict(row)
    if epoch:
        served["block_number"] = row["block_number"] + epoch * geometry.length
        served["block_time"] = row["block_time"] + epoch * geometry.span_seconds
        served["tx_hash"] = epoch_tx_hash(row["tx_hash"], epoch)
    return served


def row_key(row: dict) -> Key:
    return (row["block_number"], row["log_index"], row["tx_hash"])


def encode_cursor(from_block: int, to_block: int, key: Key) -> str:
    doc = {"f": from_block, "t": to_block, "b": key[0], "l": key[1], "h": key[2]}
    raw = json.dumps(doc, separators=(",", ":")).encode()
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def decode_cursor(cursor: str, from_block: int, to_block: int) -> Key:
    try:
        padded = cursor + "=" * (-len(cursor) % 4)
        doc = json.loads(base64.urlsafe_b64decode(padded.encode()))
        key = (int(doc["b"]), int(doc["l"]), str(doc["h"]))
        cursor_range = (int(doc["f"]), int(doc["t"]))
    except (ValueError, KeyError, TypeError) as exc:
        raise CursorError("cursor không hợp lệ") from exc
    if cursor_range != (from_block, to_block):
        raise CursorError("cursor không khớp from_block/to_block")
    return key


def page_transfers(
    fetch_blocks: FetchBlocks,
    geometry: Geometry,
    from_block: int,
    to_block: int,
    after: Key | None,
    limit: int,
) -> tuple[list[dict], Key | None]:
    """Một trang ``≤ limit`` bản ghi của khoảng ảo ``[from_block, to_block]`` sau ``after``.

    Trả về ``(rows, next_key)``; ``next_key`` None ⇒ đã hết khoảng.
    ``fetch_blocks(p_from, p_to, min_rows)`` trả trọn block vật lý (``db.fetch_whole_blocks``).
    """
    start = from_block if after is None else max(from_block, after[0])
    collected: list[dict] = []
    for epoch, p_from, p_to in geometry.segments(start, to_block):
        cursor_block = p_from
        while cursor_block <= p_to and len(collected) <= limit:
            rows = fetch_blocks(cursor_block, p_to, limit + 1 - len(collected))
            if not rows:
                break
            served = sorted((serve_row(row, epoch, geometry) for row in rows), key=row_key)
            if after is not None:
                served = [row for row in served if row_key(row) > after]
            collected.extend(served)
            cursor_block = rows[-1]["block_number"] + 1
        if len(collected) > limit:
            break
    if len(collected) > limit:
        page = collected[:limit]
        return page, row_key(page[-1])
    return collected, None
