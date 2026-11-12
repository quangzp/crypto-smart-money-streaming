"""Con trỏ + lease theo dải block (T3.0b): cùng một bộ test cho ``InMemoryRangeStore`` và
``PostgresRangeStore`` (fixture ``pg`` — skip khi không có Postgres, CI có service)."""

from __future__ import annotations

import pytest

from smplatform.ingest.ranges import InMemoryRangeStore, PostgresRangeStore, Range


class Clock:
    def __init__(self) -> None:
        self.t = 1_000_000.0

    def __call__(self) -> float:
        return self.t


def _memory(clock: Clock) -> InMemoryRangeStore:
    return InMemoryRangeStore(start_block=100, range_blocks=10, lease_seconds=60, clock=clock)


def _postgres(pg, clock: Clock, monkeypatch) -> PostgresRangeStore:
    import smplatform.ingest.ranges as ranges_module

    monkeypatch.setattr(ranges_module.time, "time", clock)
    return PostgresRangeStore(pg, "t", start_block=100, range_blocks=10, lease_seconds=60)


@pytest.fixture(params=["memory", "postgres"])
def store_and_clock(request, monkeypatch):
    clock = Clock()
    if request.param == "memory":
        return _memory(clock), clock
    return _postgres(request.getfixturevalue("pg"), clock, monkeypatch), clock


def test_claims_consecutive_ranges_up_to_target(store_and_clock) -> None:
    store, _ = store_and_clock
    assert store.claim(target=125, owner="a") == Range(100, 109)
    assert store.claim(target=125, owner="a") == Range(110, 119)
    assert store.claim(target=125, owner="a") == Range(120, 125), "dải cuối bị chặn bởi target"
    assert store.claim(target=125, owner="a") is None, "hết việc tới target"
    # target tăng ⇒ có việc mới, nối tiếp (không chồng lấn)
    assert store.claim(target=140, owner="a") == Range(126, 135)


def test_committed_through_only_counts_contiguous_done(store_and_clock) -> None:
    store, _ = store_and_clock
    first = store.claim(125, "a")
    second = store.claim(125, "a")
    assert store.committed_through() is None
    store.complete(second, rows=5, pages=1)
    assert store.committed_through() is None, "dải 2 xong nhưng dải 1 chưa ⇒ chưa chốt"
    store.complete(first, rows=7, pages=1)
    assert store.committed_through() == 119


def test_expired_lease_is_reclaimed_by_another_worker(store_and_clock) -> None:
    store, clock = store_and_clock
    taken = store.claim(125, "a")
    assert store.claim(125, "b") == Range(110, 119), "lease còn hạn ⇒ không bị lấy"
    clock.t += 120  # cả hai lease hết hạn
    reclaimed = store.claim(125, "c")
    assert (reclaimed.from_block, reclaimed.to_block) == (taken.from_block, taken.to_block)
    assert reclaimed.attempt == 2
    store.complete(reclaimed, rows=1, pages=1)
    assert store.committed_through() == 109


def test_done_range_is_never_handed_out_again(store_and_clock) -> None:
    store, clock = store_and_clock
    claimed = store.claim(109, "a")
    store.complete(claimed, rows=3, pages=1)
    clock.t += 10_000
    assert store.claim(109, "b") is None


def test_postgres_start_block_is_fixed_after_first_run(pg) -> None:
    first = PostgresRangeStore(pg, "s", start_block=500, range_blocks=10)
    again = PostgresRangeStore(pg, "s", start_block=9_999, range_blocks=10)
    assert first.start_block == again.start_block == 500, "chạy lại không dời con trỏ đã chốt"
    assert again.claim(520, "w") == Range(500, 509)
