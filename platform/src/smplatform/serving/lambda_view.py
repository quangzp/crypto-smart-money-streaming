"""Gộp hai tầng Lambda khi đọc (``tasks/fault-tolerance-plan.md`` D1).

``alerts`` (Real-time, ``provisional``) và ``alerts_final`` (Batching, ``final`` | ``retracted``)
có cùng khóa ``(tx_hash, log_index)``. Bản đã chốt luôn thắng; alert chỉ có ở batch (Real-time
bỏ lỡ) vẫn hiện.
"""

from __future__ import annotations

from collections.abc import Iterable

PROVISIONAL = "provisional"
RETRACTED = "retracted"


def _key(row: dict) -> tuple[str, int]:
    return row["tx_hash"], int(row["log_index"])


def merge_alerts(provisional: Iterable[dict], final: Iterable[dict]) -> list[dict]:
    """Trả về danh sách đã gộp, mới nhất trước; mỗi dòng có ``signal_state``."""
    merged: dict[tuple[str, int], dict] = {}
    for row in provisional:
        merged[_key(row)] = {**row, "signal_state": PROVISIONAL}
    for row in final:
        merged[_key(row)] = dict(row)
    return sorted(merged.values(), key=lambda r: (-r["ts"], r["tx_hash"], r["log_index"]))
