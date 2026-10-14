from __future__ import annotations

import os
from functools import lru_cache
from pathlib import Path

import yaml

from smplatform.core.labels import Label, LabelRegistry

REPO_ROOT = Path(__file__).resolve().parents[4]
LABELS_PATH = Path(os.environ.get("LABELS_PATH", REPO_ROOT / "config" / "seed_addresses.yaml"))
BASELINE_PATH = REPO_ROOT / "config" / "exchange_baseline.yaml"


def read_registry(path: str | Path) -> LabelRegistry:
    doc = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    return LabelRegistry(
        [
            Label(
                address=row["address"].lower(),
                entity_name=row["entity_name"],
                entity_type=row["entity_type"],
                source_tag=row.get("source_tag", ""),
            )
            for row in doc["addresses"]
        ]
    )


@lru_cache(maxsize=4)
def load_registry(path: str = str(LABELS_PATH)) -> LabelRegistry:
    return read_registry(path)


def load_baselines(path: str | Path | None = None) -> dict[str, float]:
    path = Path(path) if path else BASELINE_PATH
    if not path.exists():
        return {}
    doc = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    return {k: float(v) for k, v in (doc.get("eth_balance") or {}).items()}
