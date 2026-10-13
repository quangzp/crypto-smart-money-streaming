"""Unit test VirtualClock — ngữ nghĩa speed theo Data API contract v1 (1x = 1 block/giây)."""

from __future__ import annotations

from simulator.clock import VirtualClock


def test_head_starts_at_min_block() -> None:
    clock = VirtualClock(min_block=100, max_block=200, speed=1.0)
    assert clock.head() == 100


def test_head_advances_with_speed(monkeypatch) -> None:
    import simulator.clock as clock_module

    now = {"t": 0.0}
    monkeypatch.setattr(clock_module.time, "monotonic", lambda: now["t"])
    clock = VirtualClock(min_block=0, max_block=1_000_000, speed=100.0)
    first = clock.head()
    now["t"] += 0.05  # 50ms ở 100 block/giây = +5 block
    assert clock.head() - first == 5


def test_head_clamped_at_max_without_loop() -> None:
    clock = VirtualClock(min_block=0, max_block=10, speed=1000.0, start_block=10)
    for _ in range(3):
        assert clock.head() == 10


def test_loop_wraps_to_window_start(monkeypatch) -> None:
    import simulator.clock as clock_module

    now = {"t": 0.0}
    monkeypatch.setattr(clock_module.time, "monotonic", lambda: now["t"])
    clock = VirtualClock(min_block=0, max_block=10, speed=1000.0, loop=True, start_block=10)
    seen = set()
    for _ in range(50):
        now["t"] += 0.002  # 2ms/bước = +2 block ở 1000x → tất yếu vượt max và wrap
        seen.add(clock.head())
    assert any(block < 5 for block in seen), "loop phải quay về đầu cửa sổ"


def test_seek_clamps_into_window() -> None:
    clock = VirtualClock(min_block=100, max_block=200, speed=1.0)
    assert clock.seek(50) == 100
    assert clock.seek(500) == 200
    assert clock.seek(150) == 150


def test_invalid_speed_rejected() -> None:
    clock = VirtualClock(min_block=0, max_block=10)
    try:
        clock.set_speed(0)
    except ValueError:
        return
    raise AssertionError("speed=0 phải bị từ chối")
