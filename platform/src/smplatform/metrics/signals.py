"""Phân loại trạng thái 24h (bullish / neutral / bearish) cho khối "Featured indicators".

Nguyên tắc: so giá trị 24h gần nhất với phân phối của chính chỉ số đó trong 30 ngày (z-score /
phân vị) thay vì ngưỡng tuyệt đối — sàn/thời kỳ khác nhau có quy mô khác nhau. Ngưỡng tuyệt đối
chỉ dùng khi chỉ số có ý nghĩa kinh tế sẵn (funding rate dương/âm, taker ratio quanh 1).
Đây là heuristic mô tả, KHÔNG phải khuyến nghị đầu tư.
"""

from __future__ import annotations

import statistics
from dataclasses import dataclass

BULLISH, NEUTRAL, BEARISH = "bullish", "neutral", "bearish"


@dataclass(frozen=True)
class Signal:
    status: str
    reason: str


def zscore(value: float, history: list[float]) -> float | None:
    if len(history) < 7:
        return None
    sd = statistics.pstdev(history)
    if sd == 0:
        return None
    return (value - statistics.fmean(history)) / sd


def percentile_rank(value: float, history: list[float]) -> float | None:
    if len(history) < 7:
        return None
    return sum(1 for h in history if h <= value) / len(history)


def classify(
    metric_id: str,
    last_24h: float | None,
    daily_30d: list[float],
    change_7d_pct: float | None = None,
) -> Signal:
    if last_24h is None:
        return Signal(NEUTRAL, "chưa đủ dữ liệu")

    if metric_id == "exchange_netflow":
        z = zscore(last_24h, daily_30d)
        if z is None:
            return Signal(NEUTRAL, "chưa đủ 7 ngày dữ liệu")
        if z > 1:
            return Signal(BEARISH, f"nạp sàn cao bất thường (z={z:+.1f} so với 30 ngày)")
        if z < -1:
            return Signal(BULLISH, f"rút khỏi sàn mạnh (z={z:+.1f} so với 30 ngày)")
        return Signal(NEUTRAL, f"trong biên độ bình thường (z={z:+.1f})")

    if metric_id == "exchange_reserve":
        if change_7d_pct is None:
            return Signal(NEUTRAL, "chưa đủ 7 ngày dữ liệu")
        if change_7d_pct < -1:
            return Signal(BULLISH, f"reserve giảm {change_7d_pct:.1f}% trong 7 ngày")
        if change_7d_pct > 1:
            return Signal(BEARISH, f"reserve tăng {change_7d_pct:+.1f}% trong 7 ngày")
        return Signal(NEUTRAL, f"reserve đi ngang ({change_7d_pct:+.1f}% / 7 ngày)")

    if metric_id == "exchange_whale_ratio":
        rank = percentile_rank(last_24h, daily_30d)
        if last_24h >= 0.85 or (rank is not None and rank >= 0.8):
            return Signal(BEARISH, f"cá voi chiếm {last_24h:.0%} dòng nạp sàn")
        if rank is not None and rank <= 0.2:
            return Signal(BULLISH, f"tỷ trọng cá voi thấp ({last_24h:.0%})")
        return Signal(NEUTRAL, f"tỷ trọng cá voi {last_24h:.0%}")

    if metric_id == "fund_netflow":
        z = zscore(last_24h, daily_30d)
        if z is not None and z > 1:
            return Signal(BULLISH, f"smart money tích lũy (z={z:+.1f})")
        if z is not None and z < -1:
            return Signal(BEARISH, f"smart money phân phối (z={z:+.1f})")
        return Signal(NEUTRAL, "smart money không có động thái lớn")

    if metric_id == "whale_alerts":
        n = int(last_24h)
        if n >= 3:
            return Signal(BEARISH, f"{n} lần quỹ nạp ≥ $1M lên sàn trong 24h")
        if n >= 1:
            return Signal(NEUTRAL, f"{n} lần quỹ nạp ≥ $1M lên sàn trong 24h")
        return Signal(BULLISH, "không có cảnh báo xả hàng trong 24h")

    if metric_id == "funding_rate":
        if last_24h > 0.03:
            return Signal(BEARISH, f"funding {last_24h:.4f}% — phe long quá nóng")
        if last_24h < 0:
            return Signal(BULLISH, f"funding âm {last_24h:.4f}% — phe short trả phí")
        return Signal(NEUTRAL, f"funding {last_24h:.4f}%")

    if metric_id == "open_interest":
        if change_7d_pct is None:
            return Signal(NEUTRAL, "chưa đủ dữ liệu")
        if change_7d_pct > 10:
            return Signal(BEARISH, f"OI tăng {change_7d_pct:+.1f}% / 7 ngày — đòn bẩy tích tụ")
        if change_7d_pct < -10:
            return Signal(BULLISH, f"OI giảm {change_7d_pct:.1f}% / 7 ngày — xả đòn bẩy")
        return Signal(NEUTRAL, f"OI {change_7d_pct:+.1f}% / 7 ngày")

    if metric_id == "taker_buy_sell_ratio":
        if last_24h > 1.05:
            return Signal(BULLISH, f"taker mua áp đảo ({last_24h:.2f})")
        if last_24h < 0.95:
            return Signal(BEARISH, f"taker bán áp đảo ({last_24h:.2f})")
        return Signal(NEUTRAL, f"cân bằng ({last_24h:.2f})")

    return Signal(NEUTRAL, "")
