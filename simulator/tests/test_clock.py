"""Unit test VirtualClock — speed (1x = 1 block/giây) + block ảo / replay epoch (contract §5)."""

from __future__ import annotations

from simulator.server.clock import VirtualClock


def test_head_starts_at_min_block() -> None:
    clock = VirtualClock(min_block=100, max_block=200, speed=1.0)
    assert clock.head() == 100


def test_head_advances_with_speed(monkeypatch) -> None:
    import simulator.server.clock as clock_module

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


def test_loop_head_keeps_increasing_across_epochs(monkeypatch) -> None:
    """Contract §5.2: loop chạy trên block ảo đơn điệu — không quay về đầu cửa sổ;
    block vật lý ``physical(v)`` mới quay vòng, epoch tăng mỗi vòng."""
    import simulator.server.clock as clock_module

    now = {"t": 0.0}
    monkeypatch.setattr(clock_module.time, "monotonic", lambda: now["t"])
    clock = VirtualClock(min_block=0, max_block=10, speed=1000.0, loop=True, start_block=10)
    heads = []
    for _ in range(20):
        now["t"] += 0.002  # +2 block/bước ở 1000x → vượt max_block
        heads.append(clock.head())
    assert heads == sorted(heads), "head phải đơn điệu không giảm"
    assert heads[-1] > 10
    assert clock.physical(heads[-1]) <= 10
    assert clock.epoch(heads[-1]) >= 1
    assert clock.status()["replay_epoch"] == clock.epoch(clock.head())


def test_epoch_and_physical_mapping() -> None:
    clock = VirtualClock(min_block=100, max_block=109)  # L = 10
    assert (clock.epoch(100), clock.physical(100)) == (0, 100)
    assert (clock.epoch(109), clock.physical(109)) == (0, 109)
    assert (clock.epoch(110), clock.physical(110)) == (1, 100)
    assert (clock.epoch(125), clock.physical(125)) == (2, 105)


def test_loop_off_stops_at_end_of_current_epoch(monkeypatch) -> None:
    import simulator.server.clock as clock_module

    now = {"t": 0.0}
    monkeypatch.setattr(clock_module.time, "monotonic", lambda: now["t"])
    clock = VirtualClock(min_block=0, max_block=9, speed=1000.0, loop=True, start_block=12)
    clock.set_loop(False)
    now["t"] += 1.0
    assert clock.head() == 19  # cuối epoch 1, không lùi về max_block


def test_seek_clamps_into_window() -> None:
    clock = VirtualClock(min_block=100, max_block=200, speed=1.0)
    assert clock.seek(50) == 100
    assert clock.seek(500) == 200
    assert clock.seek(150) == 150


def test_seek_with_loop_accepts_virtual_block() -> None:
    clock = VirtualClock(min_block=100, max_block=200, speed=1.0, loop=True)
    assert clock.seek(450) == 450
    assert clock.epoch(450) == 3


def test_invalid_speed_rejected() -> None:
    clock = VirtualClock(min_block=0, max_block=10)
    try:
        clock.set_speed(0)
    except ValueError:
        return
    raise AssertionError("speed=0 phải bị từ chối")
