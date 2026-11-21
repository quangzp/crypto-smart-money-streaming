"""D2 — đối chiếu tập alert giữa luồng Real-time và Batching (``tasks/fault-tolerance-plan.md``).

Luật alert được cài hai lần: ``smplatform.processing.common.rules`` (Real-time) và
``smbatch.rules.transform`` (Batching). **Batching là chuẩn**; mọi chỗ lệch phải rơi vào một nguyên
nhân đã biết, nếu không là ``unexplained`` ⇒ FAIL.

Nguyên nhân được chấp nhận (thiết kế Lambda, không phải lỗi):

- ``realtime_not_seen``: giao dịch không có trong silver Real-time (stream bắt đầu muộn hơn
  dải batch, mất offset Kafka quá retention, poller bỏ ví). Batching bù.
- ``batch_not_seen``: giao dịch không có trong silver Batching (bị quarantine, batch chưa chạy tới).
  Lượt chốt (D1) rút lại alert đó với lý do ``source_missing``.
- ``adaptive_zscore``: Batching nâng severity theo z-score (``detection_rule = adaptive_zscore``),
  Real-time không có baseline lịch sử.
- ``deposit_label``: đích là ví deposit *suy ra*, không có trong nhãn chung (seed + nhãn tay). Hai
  heuristic khác nhau (Batching: ≥ N lần chuyển tiếp trong T giờ, as-of; Real-time: tỉ lệ chuyển
  vào một sàn, chạy theo job ``wallets``) và nhãn của Real-time trễ một chu kỳ.
- ``price_source``: ``value_usd`` hai bên lệch quá ``tolerance`` (Real-time lấy giá trong bản tin
  nguồn, Batching lấy ``prices_daily``) ⇒ khác phía ngưỡng.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Mapping
from dataclasses import dataclass, field

from smbatch.verify.invariants import FAIL, PASS, SAMPLE, CheckResult

MATCH = "match"
SEVERITY = "severity_diff"
ONLY_BATCH = "only_batch"
ONLY_REALTIME = "only_realtime"

REALTIME_NOT_SEEN = "realtime_not_seen"
BATCH_NOT_SEEN = "batch_not_seen"
ADAPTIVE_ZSCORE = "adaptive_zscore"
DEPOSIT_LABEL = "deposit_label"
PRICE_SOURCE = "price_source"
UNEXPLAINED = "unexplained"

DEFAULT_TOLERANCE = 0.005  # lệch value_usd tương đối coi là khác giá


@dataclass(frozen=True)
class AlertView:
    """Phần của một alert cần cho phép so — đọc được từ gold của cả hai luồng."""

    severity: str
    value_usd: float
    to_address: str
    detection_rule: str | None = None


@dataclass
class ParityReport:
    realtime_total: int = 0
    batch_total: int = 0
    matched: int = 0
    # (loại lệch, nguyên nhân) → số alert / vài alert_id mẫu
    diffs: Counter = field(default_factory=Counter)
    samples: dict[str, list[str]] = field(default_factory=dict)

    def add(self, kind: str, reason: str, alert_id: str) -> None:
        self.diffs[(kind, reason)] += 1
        bucket = self.samples.setdefault(f"{kind}/{reason}", [])
        if len(bucket) < SAMPLE:
            bucket.append(alert_id)

    @property
    def unexplained(self) -> int:
        return sum(n for (_, reason), n in self.diffs.items() if reason == UNEXPLAINED)

    def as_dict(self) -> dict:
        return {
            "realtime_total": self.realtime_total,
            "batch_total": self.batch_total,
            "matched": self.matched,
            "diffs": {f"{k}/{r}": n for (k, r), n in sorted(self.diffs.items())},
            "samples": self.samples,
        }


def _price_differs(a: float | None, b: float | None, tolerance: float) -> bool:
    if a is None or b is None:
        return False
    return abs(a - b) > tolerance * max(abs(a), abs(b), 1.0)


def classify(
    realtime: Mapping[str, AlertView],
    batch: Mapping[str, AlertView],
    realtime_seen: Mapping[str, float],
    batch_seen: Mapping[str, float],
    shared_cex: set[str],
    tolerance: float = DEFAULT_TOLERANCE,
) -> ParityReport:
    """So hai tập alert (khóa ``tx_hash:log_index``) và gán nguyên nhân cho từng chỗ lệch.

    ``*_seen``: ``alert_id → value_usd`` trong silver của từng luồng, chỉ cần cho các alert lệch.
    ``shared_cex``: địa chỉ CEX trong bộ nhãn chung (seed + nhãn tay) mà cả hai luồng cùng dùng.
    """
    report = ParityReport(realtime_total=len(realtime), batch_total=len(batch))
    for aid in sorted(set(realtime) | set(batch)):
        rt, bt = realtime.get(aid), batch.get(aid)
        if rt is not None and bt is not None:
            if rt.severity == bt.severity:
                report.matched += 1
            elif bt.detection_rule == ADAPTIVE_ZSCORE:
                report.add(SEVERITY, ADAPTIVE_ZSCORE, aid)
            elif _price_differs(rt.value_usd, bt.value_usd, tolerance):
                report.add(SEVERITY, PRICE_SOURCE, aid)
            else:
                report.add(SEVERITY, UNEXPLAINED, aid)
            continue
        kind, alert, own_value = (
            (ONLY_BATCH, bt, bt.value_usd) if bt is not None else (ONLY_REALTIME, rt, rt.value_usd)
        )
        other_seen = realtime_seen if kind == ONLY_BATCH else batch_seen
        if aid not in other_seen:
            report.add(kind, REALTIME_NOT_SEEN if kind == ONLY_BATCH else BATCH_NOT_SEEN, aid)
        elif alert.to_address not in shared_cex:
            report.add(kind, DEPOSIT_LABEL, aid)
        elif _price_differs(own_value, other_seen[aid], tolerance):
            report.add(kind, PRICE_SOURCE, aid)
        else:
            report.add(kind, UNEXPLAINED, aid)
    return report


def check_parity(report: ParityReport) -> CheckResult:
    """FAIL khi còn chỗ lệch không giải thích được; chi tiết kèm phân loại đầy đủ."""
    status = FAIL if report.unexplained else PASS
    return CheckResult("D2", "rule_parity", status, report.as_dict())


def diff_ids(realtime: Mapping[str, AlertView], batch: Mapping[str, AlertView]) -> set[str]:
    """Các alert chỉ có ở một bên — chỉ những alert này cần tra silver."""
    return set(realtime) ^ set(batch)
