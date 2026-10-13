"""Label Registry — địa chỉ ví → thực thể (entity) + loại (FUND_MM | CEX | OTHER | UNKNOWN).

Nguồn: ``config/seed_addresses.yaml`` (dawsbot/eth-labels, T1.3). Dùng chung cho poller (gắn nhãn
khi kiểm chất lượng), Spark (broadcast join) và API (tra ví). Địa chỉ không có trong danh bạ là
``UNKNOWN`` — phần lớn là ví người dùng / contract.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path

import yaml

# Trong repo: <root>/config/seed_addresses.yaml · trong container: đặt LABELS_PATH
DEFAULT_PATH = Path(
    os.environ.get(
        "LABELS_PATH", Path(__file__).resolve().parents[3] / "config" / "seed_addresses.yaml"
    )
)
UNKNOWN = "UNKNOWN"


@dataclass(frozen=True)
class Label:
    address: str
    entity_name: str
    entity_type: str  # FUND_MM | CEX | OTHER | UNKNOWN
    source_tag: str = ""

    @property
    def known(self) -> bool:
        return self.entity_type != UNKNOWN


class LabelRegistry:
    def __init__(self, labels: list[Label]) -> None:
        self._by_address = {label.address: label for label in labels}

    @classmethod
    def from_yaml(cls, path: str | Path = DEFAULT_PATH) -> LabelRegistry:
        doc = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
        return cls(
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

    def get(self, address: str | None) -> Label:
        if not address:
            return Label("", "", UNKNOWN)
        address = address.lower()
        return self._by_address.get(address) or Label(address, "", UNKNOWN)

    def addresses(self) -> list[str]:
        return sorted(self._by_address)

    def entities(self, entity_type: str | None = None) -> list[str]:
        return sorted(
            {
                label.entity_name
                for label in self._by_address.values()
                if entity_type is None or label.entity_type == entity_type
            }
        )

    def addresses_of(self, entity_name: str) -> list[str]:
        return sorted(
            a for a, label in self._by_address.items() if label.entity_name == entity_name
        )

    def search(self, query: str, limit: int = 10) -> list[Label]:
        q = query.strip().lower()
        if not q:
            return []
        hits = [
            label
            for label in self._by_address.values()
            if label.address.startswith(q)
            or q in label.entity_name.lower()
            or q in label.source_tag.lower()
        ]
        return sorted(hits, key=lambda label: (not label.address.startswith(q), label.entity_name))[
            :limit
        ]

    def __len__(self) -> int:
        return len(self._by_address)


@lru_cache(maxsize=4)
def load_registry(path: str = str(DEFAULT_PATH)) -> LabelRegistry:
    return LabelRegistry.from_yaml(path)
