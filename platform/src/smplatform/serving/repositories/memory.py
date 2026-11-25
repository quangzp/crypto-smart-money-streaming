from __future__ import annotations

from smplatform.core.flows import Points, WalletView
from smplatform.serving.lambda_view import merge_alerts


class MemoryRepository:
    def __init__(
        self,
        points: Points,
        alerts: list[dict],
        wallets: dict[str, WalletView],
        reserve_relative: bool = True,
        final_alerts: list[dict] | None = None,
        finalized_through: int | None = None,
    ) -> None:
        self.reserve_relative = reserve_relative
        self._points = {k: sorted(v.items()) for k, v in points.items()}
        self._alerts = merge_alerts(alerts, final_alerts or [])
        self._finalized_through = finalized_through
        self._wallets = wallets

    def points(
        self, metric: str, entity: str, interval: str, start: int, end: int
    ) -> list[tuple[int, float]]:
        return [
            (t, v) for t, v in self._points.get((metric, entity, interval), []) if start <= t <= end
        ]

    def entities(self, metric: str) -> list[str]:
        return sorted({e for (m, e, _i) in self._points if m == metric and e != "all"})

    def alerts(self, limit: int = 50, before: int | None = None) -> list[dict]:
        rows = (a for a in self._alerts if before is None or a["ts"] < before)
        return [a for _, a in zip(range(limit), rows, strict=False)]

    def finalized_through(self) -> int | None:
        return self._finalized_through

    def wallet(self, address: str) -> dict | None:
        view = self._wallets.get(address.lower())
        if view is None:
            return None
        return {"profile": view.profile, "daily": view.daily, "counterparties": view.counterparties}

    def wallet_transfers(
        self, address: str, limit: int = 50, before: int | None = None
    ) -> list[dict]:
        view = self._wallets.get(address.lower())
        if view is None:
            return []
        return [t for t in view.transfers if before is None or t["ts"] < before][:limit]

    def latest_ts(self, metric: str = "exchange_netflow") -> int | None:
        series = self._points.get((metric, "all", "1h"))
        return series[-1][0] if series else None

    def top_wallets(self, limit: int = 50, entity_type: str | None = None) -> list[dict]:
        rows = [
            v.profile
            for v in self._wallets.values()
            if entity_type is None or v.profile["entity_type"] == entity_type
        ]
        return sorted(rows, key=lambda p: -(p["in_usd"] + p["out_usd"]))[:limit]
