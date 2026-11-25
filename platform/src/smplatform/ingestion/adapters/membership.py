from __future__ import annotations

from typing import Any


class StaticMembership:
    def __init__(self, index: int, count: int) -> None:
        self._shard = (index, count)

    def shard(self) -> tuple[int, int]:
        return self._shard

    def leave(self) -> None:
        pass


class RedisMembership:
    PREFIX = "poller:member:"

    def __init__(self, member_id: str, ttl_s: int, client: Any = None) -> None:
        if client is None:
            from smplatform.infra.redis import connect

            client = connect()
        self._r = client
        self.member_id = member_id
        self.ttl_s = ttl_s

    def shard(self) -> tuple[int, int]:
        self._r.set(self.PREFIX + self.member_id, "1", ex=self.ttl_s)
        members = {k.removeprefix(self.PREFIX) for k in self._r.scan_iter(match=self.PREFIX + "*")}
        ordered = sorted(members | {self.member_id})
        return ordered.index(self.member_id), len(ordered)

    def leave(self) -> None:
        self._r.delete(self.PREFIX + self.member_id)
