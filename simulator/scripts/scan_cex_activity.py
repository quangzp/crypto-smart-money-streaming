"""Chọn ví NÓNG đang hoạt động của các sàn lớn từ Dune Spellbook → config/cex_hot_wallets.txt.

Vì sao cần: eth-labels v1 (nguồn T1.3) không có ví nóng Binance (Binance 14/15/16…) và Bybit —
danh bạ cũ chỉ có ví NẠP TIỀN đã ngừng dùng (Binance: 18 giao dịch / 30 ngày) → Exchange Flows sai.
Spellbook (``cex_evms_addresses.sql``, commit pin trong build_seed_addresses.py) có nhãn ví nóng.

Cách chọn (1 lệnh gọi Etherscan / ứng viên, ~2,5 lệnh/giây):
  ứng viên = distinct_name dạng "<Sàn>" hoặc "<Sàn> <số>" (ví nóng đánh số, không phải ví nạp)
  điểm hoạt động = số giao dịch ETH trong ``--days`` ngày (trần 1.000 của gói free)
  giữ ``--top`` ví hoạt động nhất mỗi sàn → allowlist (commit vào git, build tái lập được)

    ETHERSCAN_API_KEY=… python simulator/scripts/scan_cex_activity.py --sql cex_evms_addresses.sql
"""

from __future__ import annotations

import argparse
import os
import re
import sys
import time
from collections import defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from simulator.backfill.etherscan import EtherscanClient  # noqa: E402

EXCHANGES = [
    "Binance",
    "Coinbase",
    "OKX",
    "Bybit",
    "Kraken",
    "Bitfinex",
    "KuCoin",
    "Gemini",
    "Upbit",
    "Bitget",
    "Bithumb",
    "Crypto.com",
    "HTX",
]
ROW_RE = re.compile(r"\(\s*(0x[0-9a-fA-F]{40})\s*,\s*'([^']+)'\s*,\s*'([^']+)'")


def candidates(sql: str) -> list[tuple[str, str, str]]:
    out = []
    for address, cex, name in ROW_RE.findall(sql):
        if cex in EXCHANGES and re.fullmatch(rf"{re.escape(cex)}( \d+)?", name.strip()):
            out.append((address.lower(), cex, name.strip()))
    return sorted(set(out))


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--sql", type=Path, required=True)
    ap.add_argument(
        "--out",
        type=Path,
        default=Path(__file__).resolve().parents[2] / "config" / "cex_hot_wallets.txt",
    )
    ap.add_argument("--days", type=int, default=7)
    ap.add_argument("--top", type=int, default=6)
    ap.add_argument("--pace", type=float, default=2.5)
    args = ap.parse_args()

    client = EtherscanClient(os.environ["ETHERSCAN_API_KEY"], pace_per_sec=args.pace)
    now = int(time.time())
    head, start = client.block_by_time(now), client.block_by_time(now - args.days * 86400)
    scores: dict[str, list[tuple[int, str, str]]] = defaultdict(list)
    cands = candidates(args.sql.read_text(encoding="utf-8"))
    print(f"{len(cands)} ứng viên ví nóng · khoảng block [{start}, {head}]")
    for i, (address, cex, name) in enumerate(cands, 1):
        n = len(client.account_txs(address, start, head, 1, 1000).get("result") or [])
        scores[cex].append((n, name, address))
        if i % 50 == 0:
            print(f"  {i}/{len(cands)}")

    lines = [
        f"# Ví nóng sàn đang hoạt động — chọn bởi simulator/scripts/scan_cex_activity.py "
        f"({time.strftime('%Y-%m-%d', time.gmtime(now))}, {args.days} ngày, top {args.top}/sàn).",
        "# Định dạng: <address> <tab> <sàn> <tab> <tên Spellbook> <tab> <số giao dịch ETH>",
    ]
    for cex in EXCHANGES:
        active = sorted((s for s in scores[cex] if s[0] > 0), reverse=True)[: args.top]
        for n, name, address in active:
            lines.append(f"{address}\t{cex}\t{name}\t{n}")
        print(f"{cex:<11} giữ {len(active)}: {[f'{name}({n})' for n, name, _ in active]}")
    args.out.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"→ {args.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
