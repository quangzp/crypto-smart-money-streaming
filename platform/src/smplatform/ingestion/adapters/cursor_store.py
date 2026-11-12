from __future__ import annotations


class MemoryCursorStore:
    def __init__(self) -> None:
        self._data: dict[str, int] = {}

    def get(self, address: str) -> int | None:
        return self._data.get(address)

    def set(self, address: str, block: int) -> None:
        self._data[address] = block


class RedisCursorStore:
    def __init__(self, url: str = "") -> None:
        from smplatform.infra.redis import connect

        self._r = connect(url)

    def get(self, address: str) -> int | None:
        value = self._r.get(f"poller:cursor:{address}")
        return int(value) if value is not None else None

    def set(self, address: str, block: int) -> None:
        self._r.set(f"poller:cursor:{address}", block)
