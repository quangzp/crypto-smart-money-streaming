"""Sinh dòng tiền ETH/stablecoin TỔNG HỢP (synthetic) nhiều tuần cho 170 ví seed — dữ liệu demo.

Mục đích: có đủ khối lượng (~50k transfer / 60 ngày) để phát triển dashboard và test pipeline khi
chưa crawl Etherscan thật. KHÔNG phải dữ liệu thị trường thật: dùng ví thật trong danh bạ nhưng
giao dịch là mô phỏng (đánh dấu trong bảng ``scenarios`` id ``market_synthetic``).

Mô hình (deterministic theo ``seed``):
- "Áp lực" theo ngày p ∈ [-1, 1] (AR(1)): p > 0 → nạp sàn nhiều hơn, quỹ xả lên sàn; p < 0 → rút
  về ví
- Mỗi giờ (Poisson): retail nạp/rút sàn (lognormal), chuyển nội bộ cùng sàn (phải bị loại khỏi
  flow), chuyển giữa 2 sàn, quỹ → sàn (≥ $1M thường xuyên → Whale Alert), sàn → quỹ, nội bộ quỹ,
  USDT/USDC
- ``block_time`` là thời gian thật (giờ UTC), ``block_number`` = mốc − Δt/12s → khớp tài liệu Data
  API
"""

from __future__ import annotations

import argparse
import hashlib
import math
import random
import time
from collections import defaultdict
from pathlib import Path

import yaml

from simulator.db import connect, upsert_seed_addresses, upsert_transfers

ANCHOR_BLOCK = 24_000_000
SECONDS_PER_BLOCK = 12
TOKENS = {
    "ETH": (None, 18),
    "USDT": ("0xdac17f958d2ee523a2206206994597c13d831ec7", 6),
    "USDC": ("0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48", 6),
}
EXCHANGE_WEIGHT = {"Binance": 0.33, "Coinbase": 0.2, "OKX": 0.11, "Bybit": 0.08, "Kraken": 0.06}


def _poisson(rng: random.Random, lam: float) -> int:
    # Knuth — đủ nhanh với λ nhỏ (< 30)
    limit, k, p = math.exp(-lam), 0, 1.0
    while True:
        p *= rng.random()
        if p <= limit:
            return k
        k += 1


def _addr(tag: str) -> str:
    return "0x" + hashlib.sha256(tag.encode()).hexdigest()[:40]


class Universe:
    def __init__(self, entries: list[dict], retail: int, rng: random.Random) -> None:
        self.cex: dict[str, list[str]] = defaultdict(list)
        self.funds: dict[str, list[str]] = defaultdict(list)
        for e in entries:
            bucket = (
                self.cex
                if e["entity_type"] == "CEX"
                else self.funds
                if e["entity_type"] == "FUND_MM"
                else None
            )
            if bucket is not None:
                bucket[e["entity_name"]].append(e["address"])
        self.retail = [_addr(f"retail:{i}") for i in range(retail)]
        names = sorted(self.cex)
        rest = (1 - sum(EXCHANGE_WEIGHT.values())) / max(1, len(names) - len(EXCHANGE_WEIGHT))
        self.cex_names = names
        self.cex_weights = [EXCHANGE_WEIGHT.get(n, rest) for n in names]
        self.fund_names = sorted(self.funds)
        self.rng = rng

    def exchange(self) -> str:
        return self.rng.choices(self.cex_names, self.cex_weights)[0]

    def cex_wallet(self, name: str | None = None) -> str:
        return self.rng.choice(self.cex[name or self.exchange()])

    def fund_wallet(self, name: str | None = None) -> str:
        return self.rng.choice(self.funds[name or self.rng.choice(self.fund_names)])

    def retail_wallet(self) -> str:
        return self.rng.choice(self.retail)


def generate(entries: list[dict], days: int, seed: int, end_time: int) -> list[dict]:
    rng = random.Random(seed)
    u = Universe(entries, retail=600, rng=rng)
    end_time -= end_time % 3600
    start_time = end_time - days * 86400
    rows: list[dict] = []
    seq = 0

    def emit(ts: int, src: str, dst: str, token: str, amount: float) -> None:
        nonlocal seq
        if src == dst or amount <= 0:
            return
        token_address, decimals = TOKENS[token]
        seq += 1
        rows.append(
            {
                "tx_hash": "0x" + hashlib.sha256(f"market:{seed}:{seq}".encode()).hexdigest(),
                "log_index": 0 if token == "ETH" else rng.randint(0, 300),
                "block_number": ANCHOR_BLOCK - (end_time - ts) // SECONDS_PER_BLOCK,
                "block_time": ts,
                "from_address": src,
                "to_address": dst,
                "token_symbol": token,
                "token_address": token_address,
                "amount_raw": str(int(round(amount * 1e6)) * 10 ** (decimals - 6)),
                "decimals": decimals,
            }
        )

    pressure = 0.0
    for day in range(days):
        pressure = max(-1.0, min(1.0, 0.75 * pressure + rng.gauss(0, 0.35)))
        dep, wd = 1 + 0.6 * pressure, 1 - 0.6 * pressure
        for hour in range(24):
            base = start_time + day * 86400 + hour * 3600

            def at() -> int:
                return base + rng.randint(0, 3599)  # noqa: B023 — base cố định trong vòng giờ

            for _ in range(_poisson(rng, 14 * dep)):  # retail nạp sàn
                emit(
                    at(),
                    u.retail_wallet(),
                    u.cex_wallet(),
                    "ETH",
                    min(3000, rng.lognormvariate(0.3, 1.3)),
                )
            for _ in range(_poisson(rng, 13 * wd)):  # retail rút về ví
                emit(
                    at(),
                    u.cex_wallet(),
                    u.retail_wallet(),
                    "ETH",
                    min(3000, rng.lognormvariate(0.3, 1.3)),
                )
            for _ in range(_poisson(rng, 0.6)):  # nội bộ hot ↔ cold cùng sàn — phải bị loại
                name = u.exchange()
                emit(at(), u.cex_wallet(name), u.cex_wallet(name), "ETH", rng.uniform(200, 4000))
            if rng.random() < 0.15:  # sàn A → sàn B
                a, b = u.exchange(), u.exchange()
                if a != b:
                    emit(at(), u.cex_wallet(a), u.cex_wallet(b), "ETH", rng.uniform(100, 2000))
            for _ in range(_poisson(rng, 0.05 * (1 + 2.5 * max(pressure, 0)))):  # quỹ xả lên sàn
                emit(at(), u.fund_wallet(), u.cex_wallet(), "ETH", rng.uniform(300, 6000))
            for _ in range(_poisson(rng, 0.05 * (1 + 2.5 * max(-pressure, 0)))):  # quỹ gom từ sàn
                emit(at(), u.cex_wallet(), u.fund_wallet(), "ETH", rng.uniform(300, 6000))
            if rng.random() < 0.03:  # nội bộ cùng quỹ — phải bị loại
                name = rng.choice(u.fund_names)
                emit(at(), u.fund_wallet(name), u.fund_wallet(name), "ETH", rng.uniform(500, 5000))
            if rng.random() < 0.04:  # quỹ → ví OTC / đối tác
                emit(at(), u.fund_wallet(), u.retail_wallet(), "ETH", rng.uniform(50, 2000))
            if rng.random() < 0.012:  # dump NHIỀU BƯỚC: quỹ → ví trung gian mới → sàn trong 1–5 giờ
                hop = _addr(f"hop:{seed}:{seq}")  # ví chưa gắn nhãn → né rule FUND_MM→CEX trực tiếp
                t1, amount = at(), rng.uniform(400, 4000)
                emit(t1, u.fund_wallet(), hop, "ETH", amount)
                emit(
                    min(end_time - 1, t1 + rng.randint(3600, 5 * 3600)),
                    hop,
                    u.cex_wallet(),
                    "ETH",
                    amount * rng.uniform(0.95, 0.999),
                )
            for token, lam in (("USDT", 8), ("USDC", 3)):
                for _ in range(_poisson(rng, lam * dep)):
                    emit(
                        at(),
                        u.retail_wallet(),
                        u.cex_wallet(),
                        token,
                        min(5e6, rng.lognormvariate(8.5, 1.6)),
                    )
                for _ in range(_poisson(rng, lam * wd)):
                    emit(
                        at(),
                        u.cex_wallet(),
                        u.retail_wallet(),
                        token,
                        min(5e6, rng.lognormvariate(8.5, 1.6)),
                    )
    rows.sort(key=lambda r: (r["block_number"], r["log_index"], r["tx_hash"]))
    return rows


def run(db_path: Path, addresses_path: Path, days: int, seed: int, end_time: int) -> dict:
    entries = yaml.safe_load(addresses_path.read_text(encoding="utf-8"))["addresses"]
    conn = connect(db_path)
    upsert_seed_addresses(
        conn, [{"address": e["address"], "source_label": e["source_label"]} for e in entries]
    )
    rows = generate(entries, days, seed, end_time)
    inserted = upsert_transfers(conn, rows)
    conn.execute(
        "INSERT OR REPLACE INTO scenarios (scenario_id, seed, expected_flag) VALUES "
        "('market_synthetic', ?, 'demo')",
        (seed,),
    )
    conn.commit()
    conn.close()
    return {
        "rows": len(rows),
        "inserted": inserted,
        "from": rows[0]["block_time"],
        "to": rows[-1]["block_time"],
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, default=Path("simulator.db"))
    parser.add_argument(
        "--addresses",
        type=Path,
        default=Path(__file__).resolve().parents[4] / "config" / "seed_addresses.yaml",
    )
    parser.add_argument("--days", type=int, default=60)
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument(
        "--end", type=int, default=int(time.time()), help="unix giây kết thúc (mặc định: bây giờ)"
    )
    args = parser.parse_args(argv)
    print(run(args.db, args.addresses, args.days, args.seed, args.end))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
