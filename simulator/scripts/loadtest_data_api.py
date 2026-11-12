"""Load test Data API v3 — đo events/s khi server chạy ở speed cao (AC T2.2: ≥1000).

Chạy THỦ CÔNG khi mock server đang chạy (control plane: POST /control/speed 100):
    python simulator/scripts/loadtest_data_api.py \
        --base-url http://localhost:8000 --seconds 10 --window-blocks 5000 --parallel 8

Mỗi vòng: cửa sổ ``[head − window, head]`` chia thành ``--parallel`` dải block kéo
song song qua ``/v3/transfers`` (phân trang bằng ``next_cursor``) — đúng cách batch
ingest (T3.0b) kéo; in tổng events, số request và events/s.
"""

from __future__ import annotations

import argparse
import asyncio
import sys
import time

import httpx

TARGET_EVENTS_PER_SEC = 1000.0
PAGE_LIMIT = 5000


async def drain_range(
    client: httpx.AsyncClient,
    base_url: str,
    from_block: int,
    to_block: int,
    stats: dict,
) -> None:
    cursor: str | None = None
    while True:
        params: dict[str, int | str] = {
            "from_block": from_block,
            "to_block": to_block,
            "limit": PAGE_LIMIT,
        }
        if cursor:
            params["cursor"] = cursor
        response = await client.get(f"{base_url}/v3/transfers", params=params)
        response.raise_for_status()
        body = response.json()
        stats["events"] += len(body["transfers"])
        stats["requests"] += 1
        cursor = body["next_cursor"]
        if cursor is None:
            return


def split_ranges(from_block: int, to_block: int, parts: int) -> list[tuple[int, int]]:
    size = max(1, (to_block - from_block + 1 + parts - 1) // parts)
    return [
        (start, min(start + size - 1, to_block)) for start in range(from_block, to_block + 1, size)
    ]


async def run_load(base_url: str, seconds: float, window_blocks: int, parallel: int) -> None:
    stats = {"events": 0, "requests": 0}
    async with httpx.AsyncClient(timeout=30.0) as client:
        head = (await client.get(f"{base_url}/v3/head")).json()["head_block"]
        from_block = max(0, head - window_blocks)
        ranges = split_ranges(from_block, head, parallel)
        print(
            f"pull window [{from_block}, {head}] = {len(ranges)} dải song song trong {seconds:.0f}s"
        )
        begin = time.perf_counter()
        deadline = begin + seconds
        while time.perf_counter() < deadline:
            await asyncio.gather(
                *(drain_range(client, base_url, lo, hi, stats) for lo, hi in ranges)
            )
        elapsed = time.perf_counter() - begin

    rate = stats["events"] / elapsed if elapsed > 0 else 0.0
    print(
        f"events={stats['events']} requests={stats['requests']} "
        f"elapsed={elapsed:.1f}s rate={rate:.0f} events/s"
    )
    if rate < TARGET_EVENTS_PER_SEC:
        print(f"⚠ dưới mục tiêu {TARGET_EVENTS_PER_SEC:.0f} events/s — kiểm tra WAL/index/worker")
    else:
        print(f"✓ đạt mục tiêu ≥ {TARGET_EVENTS_PER_SEC:.0f} events/s")


def main() -> int:
    # Windows console (cp1252) không in được glyph ✓/⚠ trong output — chuyển UTF-8
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", default="http://localhost:8000")
    parser.add_argument("--seconds", type=float, default=10.0)
    parser.add_argument("--window-blocks", type=int, default=5000)
    parser.add_argument("--parallel", type=int, default=8, help="số dải block kéo song song")
    args = parser.parse_args()
    asyncio.run(run_load(args.base_url, args.seconds, args.window_blocks, args.parallel))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
