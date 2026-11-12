"""Giám sát chất lượng silver (T3.4, thay G4 trong ``fault-tolerance.md``).

Hai việc thuần Python (không cần Spark) để test dễ, dùng chung cho hai luồng:

- ``evaluate_quarantine``: tỉ lệ quarantine của một micro-batch vượt ngưỡng (tổng, hoặc riêng một
  lý do) ⇒ ``QualityAlert``. Một lý do chiếm tỉ lệ cao thường là dấu hiệu nguồn đổi schema
  (``unexpected_field``) hay bảng giá thiếu (``missing_price``). Gốc vẫn còn ở bronze + raw nên
  không mất dữ liệu; cảnh báo chỉ để người vận hành kịp xử lý, không dừng job.
- ``late_cutoff``: bản ghi là **muộn** khi ``block_time`` cũ hơn ``max(block_time)`` đã có ở silver
  quá ``allowed_lateness``. Silver không dùng watermark: MERGE theo ``dedup_key`` và ``date`` lấy từ
  ``block_time`` nên bản muộn luôn vào đúng partition event-time. Ngày bị chạm tới là ngày gold
  cần tính lại; luồng Real-time bỏ qua bản muộn quá watermark, chỉ batch đối soát (T3.3c) bắt lại.
"""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(frozen=True)
class QuarantineThresholds:
    """Ngưỡng đọc từ ``config/gold.yaml`` mục ``quality`` (``GoldConfig``)."""

    max_ratio: float = 0.05
    max_reason_ratio: float = 0.02
    min_records: int = 100
    allowed_lateness_seconds: int = 86_400


@dataclass(frozen=True)
class QualityAlert:
    kind: str  # "quarantine_ratio" | "quarantine_reason_ratio"
    ratio: float
    threshold: float
    reason: str | None = None
    detail: dict[str, int] = field(default_factory=dict)

    def message(self) -> str:
        target = f" reason={self.reason}" if self.reason else ""
        return (
            f"[quarantine-alert] {self.kind}{target} ratio={self.ratio:.4f} "
            f"threshold={self.threshold:.4f} by_reason={self.detail}"
        )


def evaluate_quarantine(
    valid_count: int, reason_counts: dict[str, int], thresholds: QuarantineThresholds
) -> list[QualityAlert]:
    """Cảnh báo khi tỉ lệ quarantine vượt ngưỡng; batch dưới ``min_records`` bị bỏ qua (nhiễu)."""
    quarantined = sum(reason_counts.values())
    total = valid_count + quarantined
    if total == 0 or total < thresholds.min_records:
        return []
    alerts: list[QualityAlert] = []
    ratio = quarantined / total
    if ratio > thresholds.max_ratio:
        alerts.append(
            QualityAlert("quarantine_ratio", ratio, thresholds.max_ratio, None, dict(reason_counts))
        )
    for reason, count in sorted(reason_counts.items()):
        reason_ratio = count / total
        if reason_ratio > thresholds.max_reason_ratio:
            alerts.append(
                QualityAlert(
                    "quarantine_reason_ratio",
                    reason_ratio,
                    thresholds.max_reason_ratio,
                    reason,
                    dict(reason_counts),
                )
            )
    return alerts


def late_cutoff(max_block_time: int | None, thresholds: QuarantineThresholds) -> int | None:
    """Mốc ``block_time`` — bản ghi cũ hơn mốc này là muộn; ``None`` khi silver còn trống."""
    if max_block_time is None:
        return None
    return max_block_time - thresholds.allowed_lateness_seconds
