from __future__ import annotations

import bisect
from dataclasses import dataclass, field

PRICE_SYMBOL = {"ETH": "ETHUSDT", "WBTC": "BTCUSDT"}
STABLE = {"USDT", "USDC"}


@dataclass(frozen=True)
class MarketPoint:
    metric: str
    ts: int
    value: float
    symbol: str = "ETHUSDT"
    source: str = "binance"
    interval: str = "1h"

    def to_record(self) -> dict:
        return {"schema_version": "v1", **self.__dict__}


@dataclass
class PriceBook:
    series: dict[str, tuple[list[int], list[float]]] = field(default_factory=dict)

    def add(self, token: str, points: list[tuple[int, float]]) -> None:
        points = sorted(points)
        self.series[token] = ([p[0] for p in points], [p[1] for p in points])

    def price_at(self, token: str, ts: int) -> float | None:
        if token in STABLE:
            return 1.0
        if token not in self.series:
            return None
        times, values = self.series[token]
        i = bisect.bisect_right(times, ts) - 1
        if i < 0:
            return values[0] if values else None
        return values[i]
