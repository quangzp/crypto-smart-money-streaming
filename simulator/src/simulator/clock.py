"""Virtual clock — đồng hồ mô phỏng blockchain của mock server.

Ngữ nghĩa tốc độ (định nghĩa bởi Data API contract v1):
    speed = số block mô phỏng tiến thêm mỗi giây wall-time.
    1x  = 1 block/giây
    100x = 100 block/giây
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

    def _advance(self) -> None:
        now = time.monotonic()
        self._head += (now - self._anchor) * self.speed
        self._anchor = now
        span = self.max_block - self.min_block
        if span <= 0:
            self._head = float(self.max_block)
            return
        if self._head > self.max_block:
            if self.loop:
                # Loop = replay lại cửa sổ: vượt max → quay về đầu cửa sổ.
                # Modulo theo span (không span+1) để overshoot nhỏ cũng wrap ngay.
                offset = (self._head - self.min_block) % span
                self._head = float(self.min_block + offset)
            else:
                self._head = float(self.max_block)

    def head(self) -> int:
        self._advance()
        return int(self._head)

    def set_speed(self, speed: float) -> None:
        if speed <= 0:
            raise ValueError("speed must be > 0")
        self._advance()
        self.speed = float(speed)

    def seek(self, block: int) -> int:
        self._advance()
        clamped = max(self.min_block, min(self.max_block, block))
        self._head = float(clamped)
        return clamped

    def set_loop(self, enabled: bool) -> None:
        self.loop = bool(enabled)

    def status(self) -> dict:
        self._advance()
        return {
            "head_block": int(self._head),
            "min_block": self.min_block,
            "max_block": self.max_block,
            "speed": self.speed,
            "loop": self.loop,
        }
