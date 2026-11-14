"""Backfill theo window block-range (thay cho page-pagination có trần 10k free tier).

Sinh ra để vá T2.1: logic cũ paginate theo page và coi mọi status-0 là "hết dữ liệu",
nên (1) nuốt mất các ví >10k records (Binance 14 bị trống hoàn toàn), (2) mất bản ghi
khi 1 tx phát nhiều ERC-20 transfer (V2 tokentx không trả logIndex -> log_index=0 đụng
PK). Walker này quét theo khung block thích ứng trong [start_block, end_block]:

- Khung tra ve du ~offset records (tran 10k free tier) -> chia doi khung, quet lai
- Khung it records -> da quet het, tien nuoc, phong to khung (vung thua)
- Resume: watermark `backfill_progress` per (address, module), refetch INCLUSIVE
  phan biên — dedup nho PK (tx_hash, log_index) + ON CONFLICT DO NOTHING
- ERC-20: log_index = 1e9 + crc32(contract|from|to|value) % 1e9 — nhan dinh hang
  on dinh khi refetch (khong phu thuoc thu tu tra ve). Hai transfer TRONG CUNG tx
  trung hoan toan noi dung (hiem) se gop thanh 1 — da ghi ro o day.

Usage:
    ETHERSCAN_API_KEY=... python simulator/scripts/walk_window.py \
        --db simulator.db --seed config/seed_addresses.yaml \
        --start-block 25706193 [--end-block 0] [--wallets 0xabc,0xdef]
"""

from __future__ import annotations

import argparse
import sys
import time
import zlib
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from simulator.backfill.etherscan import EtherscanClient, transform_token_tx, transform_tx
from simulator.storage.sqlite import (
    connect,
    get_progress,
    record_progress,
    save_raw,
    upsert_transfers,
)

MODULES = ("txlist", "tokentx")
DEFAULT_START_BLOCK = 25_706_193  # T2.1 window: 9 tuan


def load_api_key() -> str:
    import os

    key = os.environ.get("ETHERSCAN_API_KEY")
    if key:
        return key.strip()
    env_file = Path(__file__).resolve().parents[2] / ".env"
    if env_file.exists():
        for line in env_file.read_text(encoding="utf-8").splitlines():
            if line.startswith("ETHERSCAN_API_KEY="):
                return line.split("=", 1)[1].strip()
    sys.exit("thieu ETHERSCAN_API_KEY (env hoac .env)")


def load_addresses(seed_path: Path, only: set[str] | None) -> list[str]:
    import yaml

    doc = yaml.safe_load(seed_path.read_text(encoding="utf-8"))
    addrs = [e["address"].lower() for e in doc["addresses"]]
    if only:
        addrs = [a for a in addrs if a in only]
    return addrs


def stable_log_index(entry: dict) -> int:
    payload = "|".join(
        [
            (entry.get("contractAddress") or "").lower(),
            (entry.get("from") or "").lower(),
            (entry.get("to") or "").lower(),
            str(int(entry.get("value") or 0)),
        ]
    )
    return 1_000_000_000 + zlib.crc32(payload.encode()) % 1_000_000_000


def fetch_range(
    client: EtherscanClient,
    address: str,
    module: str,
    lo: int,
    hi: int,
    offset: int,
    page: int = 1,
) -> dict:
    if module == "txlist":
        return client.account_txs(address, lo, hi, page, offset)
    return client.token_transfers(address, lo, hi, page, offset)


def walk_module(
    client: EtherscanClient,
    conn,
    address: str,
    module: str,
    args,
    errors: list[str],
) -> int:
    lo = max(args.start_block, get_progress(conn, address, module) or args.start_block)
    end_block = args.end_block
    if lo > end_block:
        return 0
    chunk = args.initial_chunk
    added = 0
    chunks = 0

    def note_error(msg: str) -> None:
        errors.append(msg)
        path = Path(str(args.db) + ".walk_errors.jsonl")
        with path.open("a", encoding="utf-8") as fh:
            fh.write(msg + "\n")

    while lo <= end_block:
        hi = min(lo + chunk - 1, end_block)
        attempts = 0
        while True:
            try:
                env = fetch_range(client, address, module, lo, hi, args.offset)
            except Exception as exc:  # tenacity da retry het luot
                note_error(f"{address}/{module} [{lo}-{hi}]: {exc}")
                return added
            if str(env.get("status")) != "0":
                break
            msg = str(env.get("message", ""))
            if "No transactions found" in msg:
                env = {"status": "0", "message": msg, "result": []}
                break
            attempts += 1
            if attempts > 6:
                note_error(
                    f"{address}/{module} [{lo}-{hi}]: status=0 msg={msg!r} "
                    f"result={str(env.get('result'))[:120]}"
                )
                return added
            time.sleep(min(2**attempts, 30))
        entries = env.get("result")
        entries = entries if isinstance(entries, list) else []
        chunks += 1
        print(
            f"    {address[:10]} {module} [{lo:,}-{hi:,}] chunk={chunk:,} -> {len(entries)} rows",
            flush=True,
        )
        if len(entries) >= args.offset:
            if chunk <= args.min_chunk:
                print(
                    f"    [dense] {address[:10]} {module} [{lo:,}-{hi:,}] "
                    f"page1={len(entries)} — quet pagination",
                    flush=True,
                )
                page = 2
                while True:
                    attempts_p = 0
                    while True:
                        try:
                            env_p = fetch_range(client, address, module, lo, hi, args.offset, page)
                        except Exception as exc:  # tenacity da retry het luot
                            note_error(f"{address}/{module} [{lo}-{hi}] page {page}: {exc}")
                            return added
                        if str(env_p.get("status")) != "0":
                            break
                        msg_p = str(env_p.get("message", ""))
                        if "No transactions found" in msg_p:
                            env_p = {"status": "0", "message": msg_p, "result": []}
                            break
                        attempts_p += 1
                        if attempts_p > 6:
                            note_error(
                                f"{address}/{module} [{lo}-{hi}] page {page}: status=0 {msg_p!r}"
                            )
                            return added
                        time.sleep(min(2**attempts_p, 30))
                    more = env_p.get("result")
                    more = more if isinstance(more, list) else []
                    entries.extend(more)
                    save_raw(conn, address, module, env_p)
                    if len(more) < args.offset:
                        break
                    page += 1
            else:
                chunk = max(args.min_chunk, chunk // 2)
                continue
        rows = []
        for e in entries:
            t = transform_tx(e) if module == "txlist" else transform_token_tx(e)
            if t is None:
                continue
            if module == "tokentx":
                t["log_index"] = stable_log_index(e)
            rows.append(t)
        added += upsert_transfers(conn, rows)
        save_raw(conn, address, module, env)
        record_progress(conn, address, module, hi)
        if len(entries) < chunk // 8:
            chunk = min(args.max_chunk, chunk * 2)
        lo = hi + 1
    return added


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--db", default="simulator.db")
    p.add_argument("--seed", type=Path, default=Path("config/seed_addresses.yaml"))
    p.add_argument("--start-block", type=int, default=DEFAULT_START_BLOCK)
    p.add_argument("--end-block", type=int, default=0, help="0 = head (proxy eth_blockNumber)")
    p.add_argument("--pace", type=float, default=3.0, help="key hien tai gioi han 3 req/s")
    p.add_argument(
        "--offset",
        type=int,
        default=1000,
        help="tran records/call — V2 free clamp ve 1000 bat ke offset lon hon",
    )
    p.add_argument("--initial-chunk", type=int, default=50_000)
    p.add_argument("--min-chunk", type=int, default=25)
    p.add_argument("--max-chunk", type=int, default=500_000)
    p.add_argument("--wallets", help="subset dia chi, phan tach boi dau phay")
    args = p.parse_args(argv)

    only = {w.strip().lower() for w in args.wallets.split(",")} if args.wallets else None
    addresses = load_addresses(args.seed, only)
    client = EtherscanClient(api_key=load_api_key(), pace_per_sec=args.pace)
    args.end_block = client.head_block() if args.end_block == 0 else args.end_block
    conn = connect(args.db)
    errors: list[str] = []
    total, t0 = 0, time.time()
    print(
        f"walk {len(addresses)} vi | window [{args.start_block:,} -> {args.end_block:,}]"
        f" | pace {args.pace}/s",
        flush=True,
    )

    try:
        for i, address in enumerate(addresses, 1):
            wallet_new = 0
            for module in MODULES:
                wallet_new += walk_module(client, conn, address, module, args, errors)
            total += wallet_new
            print(
                f"[{i}/{len(addresses)}] {address[:14]}... +{wallet_new:,} | total {total:,} "
                f"| {time.time() - t0:,.0f}s | errors {len(errors)}",
                flush=True,
            )
    except KeyboardInterrupt:
        print("\nngat giua chung — watermark da luu tung chunk, chay lai de resume", flush=True)
    finally:
        conn.close()

    print(
        f"\nDONE: +{total:,} transfers moi | {time.time() - t0:,.0f}s | {len(errors)} errors",
        flush=True,
    )
    for e in errors[:20]:
        print("  ERR:", e, flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
