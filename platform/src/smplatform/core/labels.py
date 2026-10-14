from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass

UNKNOWN = "UNKNOWN"


@dataclass(frozen=True)
class Label:
    address: str
    entity_name: str
    entity_type: str
    source_tag: str = ""

    @property
    def known(self) -> bool:
        return self.entity_type != UNKNOWN


class LabelRegistry:
    def __init__(self, labels: list[Label]) -> None:
        self._by_address = {label.address: label for label in labels}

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

    def with_labels(self, extra: Iterable[Label]) -> LabelRegistry:
        merged = {label.address: label for label in extra}
        merged.update(self._by_address)
        return LabelRegistry(list(merged.values()))

    def __len__(self) -> int:
        return len(self._by_address)
