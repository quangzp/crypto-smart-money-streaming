"""Virtual clock — đồng hồ mô phỏng blockchain của mock server.

Ngữ nghĩa tốc độ (Data API contract §5.1):
    speed = số block mô phỏng tiến thêm mỗi giây wall-time.
    1x  = 1 block/giây
    100x = 100 block/giây

Đồng hồ chạy trên **block ảo** ``v`` đơn điệu tăng (contract §5.2). Dataset
chỉ có các block vật lý ``[min_block, max_block]``; khi ``loop`` bật, ``v`` đi
tiếp qua ``max_block`` và mỗi vòng là một replay epoch:

    L     = max_block − min_block + 1
    epoch = (v − min_block) div L
    p     = min_block + (v − min_block) mod L      (block vật lý)

``loop`` tắt: head dừng ở cuối epoch hiện tại (epoch 0 ⇒ ``max_block``).
"""

from __future__ import annotations

import time


class VirtualClock:
    def __init__(
        self,
        min_block: int,
        max_block: int,
        speed: float = 1.0,
        loop: bool = False,
        start_block: int | None = None,
    ) -> None:
        if speed <= 0:
            raise ValueError("speed must be > 0")
        self.min_block = min_block
        self.max_block = max_block
        self.speed = float(speed)
        self.loop = loop
        self._head = float(start_block if start_block is not None else min_block)
        self._anchor = time.monotonic()

    @property
    def length(self) -> int:
        """Số block vật lý của dataset (L)."""
        return max(1, self.max_block - self.min_block + 1)

    def epoch(self, block: int) -> int:
        return max(0, (block - self.min_block) // self.length)

    def physical(self, block: int) -> int:
        return self.min_block + (block - self.min_block) % self.length

    def _epoch_end(self, block: float) -> int:
        """Block ảo cuối cùng của epoch chứa ``block``."""
        return self.min_block + (self.epoch(int(block)) + 1) * self.length - 1

    def _advance(self) -> None:
        now = time.monotonic()
        # loop tắt: dừng ở cuối epoch đang chạy (tính TRƯỚC khi tiến — sau khi tiến
        # head có thể đã nhảy sang epoch khác)
        ceiling = None if self.loop else float(self._epoch_end(self._head))
        self._head += (now - self._anchor) * self.speed
        self._anchor = now
        if ceiling is not None:
            self._head = min(self._head, ceiling)

    def head(self) -> int:
        """Block ảo hiện tại — đơn điệu không giảm (trừ ``seek`` lùi)."""
        self._advance()
        return int(self._head)

    def set_speed(self, speed: float) -> None:
        if speed <= 0:
            raise ValueError("speed must be > 0")
        self._advance()
        self.speed = float(speed)

    def seek(self, block: int) -> int:
        """Đặt head về block ảo. Loop tắt ⇒ kẹp trong ``[min_block, max_block]``;
        loop bật ⇒ mọi block ảo ``≥ min_block`` (nhảy thẳng tới epoch bất kỳ)."""
        self._advance()
        target = max(self.min_block, block)
        if not self.loop:
            target = min(target, self.max_block)
        self._head = float(target)
        return target

    def set_loop(self, enabled: bool) -> None:
        self._advance()
        self.loop = bool(enabled)

    def status(self) -> dict:
        self._advance()
        head = int(self._head)
        return {
            "head_block": head,
            "min_block": self.min_block,
            "max_block": self.max_block,
            "speed": self.speed,
            "loop": self.loop,
            "replay_epoch": self.epoch(head),
        }
