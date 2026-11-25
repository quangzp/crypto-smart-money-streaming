from __future__ import annotations

import os
from functools import lru_cache
from pathlib import Path

import yaml

from smplatform.core.labels import Label, LabelRegistry

REPO_ROOT = Path(__file__).resolve().parents[4]
LABELS_PATH = Path(os.environ.get("LABELS_PATH", REPO_ROOT / "config" / "seed_addresses.yaml"))
BASELINE_PATH = REPO_ROOT / "config" / "exchange_baseline.yaml"
MANUAL_LABELS_PATH = Path(
    os.environ.get("MANUAL_LABELS", REPO_ROOT / "config" / "manual_labels.yaml")
)
GOLD_CONFIG_PATH = Path(os.environ.get("GOLD_CONFIG", REPO_ROOT / "config" / "gold.yaml"))


def read_registry(path: str | Path) -> LabelRegistry:
    doc = yaml.safe_load(Path(path).read_text(encoding="utf-8")) or {}
    return LabelRegistry(
        [
            Label(
                address=row["address"].lower(),
                entity_name=row["entity_name"],
                entity_type=row["entity_type"],
                source_tag=row.get("source_tag", ""),
            )
            for row in doc.get("addresses") or []
        ]
    )


@lru_cache(maxsize=4)
def load_registry(
    path: str = str(LABELS_PATH), manual_path: str = str(MANUAL_LABELS_PATH)
) -> LabelRegistry:
    """Seed list + nhãn tay; nhãn tay thắng khi trùng địa chỉ — cùng thứ tự ưu tiên với
    ``smbatch.registry.job`` (D2: hai luồng phải nhìn cùng một bộ nhãn)."""
    seed = read_registry(path)
    if not Path(manual_path).exists():
        return seed
    # with_labels: bản gọi (nhãn tay) thắng phần thêm vào (seed)
    return read_registry(manual_path).with_labels([seed.get(a) for a in seed.addresses()])


@lru_cache(maxsize=1)
def alert_bands(path: str = str(GOLD_CONFIG_PATH)) -> tuple[float, float]:
    """``(threshold_usd, absolute_critical_usd)`` từ ``config/gold.yaml`` — nguồn ngưỡng chung với
    luồng Batching (``smbatch.rules.schema.load_config``). Thiếu file ⇒ giá trị mặc định AD8-2."""
    doc = {}
    if Path(path).exists():
        doc = yaml.safe_load(Path(path).read_text(encoding="utf-8")) or {}
    alerts = doc.get("alerts") or {}
    return (
        float(alerts.get("threshold_usd", 1_000_000)),
        float(alerts.get("absolute_critical_usd", 5_000_000)),
    )


def load_baselines(path: str | Path | None = None) -> dict[str, float]:
    path = Path(path) if path else BASELINE_PATH
    if not path.exists():
        return {}
    doc = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    return {k: float(v) for k, v in (doc.get("eth_balance") or {}).items()}
