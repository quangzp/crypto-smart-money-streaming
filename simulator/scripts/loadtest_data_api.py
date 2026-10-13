"""Load test Data API v1 — đo events/s khi server chạy ở speed cao (AC T2.2: ≥1000).

Chạy THỦ CÔNG khi mock server đang chạy (control plane: POST /control/speed 100):
    python simulator/scripts/loadtest_data_api.py \
        --base-url http://localhost:8000 \
        --addresses config/seed_addresses.yaml \
        --seconds 10 --window-blocks 500

Mỗi vòng: mọi address pull song song cửa sổ [head-window, head] với pagination
``next_cursor``; in tổng events, số request và events/s.
"""

from __future__ import annotations

import argparse
import asyncio
import sys
import time
from pathlib import Path

import httpx
import yaml

TARGET_EVENTS_PER_SEC = 1000.0


async def drain_address(
    client: httpx.AsyncClient,
    base_url: str,
    address: str,
    from_block: int,
    to_block: int,
    limit: int,
    stats: dict,
) -> None:
    cursor: int | None = from_block
    while cursor is not None and cursor <= to_block:
        response = await client.get(
            f"{base_url}/v1/transfers",
            params={
                "address": address,
                "from_block": cursor,
                "to_block": to_block,
                "limit": limit,
            },
        )
        response.raise_for_status()
        body = response.json()
        stats["events"] += len(body["transfers"])
        stats["requests"] += 1
        cursor = body["next_cursor"]


async def run_load(base_url: str, addresses: list[str], seconds: float, window_blocks: int) -> None:
    limit = 5000
    stats = {"events": 0, "requests": 0}
    async with httpx.AsyncClient(timeout=30.0) as client:
        head = (await client.get(f"{base_url}/v1/head")).json()["head_block"]
        from_block = max(0, head - window_blocks)
        print(
            f"pull window [{from_block}, {head}] trên {len(addresses)} address trong {seconds:.0f}s"
        )
        begin = time.perf_counter()
        deadline = begin + seconds
        while time.perf_counter() < deadline:
            await asyncio.gather(
                *(
                    drain_address(client, base_url, address, from_block, head, limit, stats)
                    for address in addresses
                )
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
    parser.add_argument("--addresses", type=Path, default=Path("config/seed_addresses.yaml"))
    parser.add_argument("--seconds", type=float, default=10.0)
    parser.add_argument("--window-blocks", type=int, default=500)
    parser.add_argument(
        "--max-addresses", type=int, default=32, help="số address pull song song mỗi vòng"
    )
    args = parser.parse_args()

    doc = yaml.safe_load(args.addresses.read_text(encoding="utf-8"))
    addresses = [entry["address"] for entry in doc["addresses"][: args.max_addresses]]
    asyncio.run(run_load(args.base_url, addresses, args.seconds, args.window_blocks))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
