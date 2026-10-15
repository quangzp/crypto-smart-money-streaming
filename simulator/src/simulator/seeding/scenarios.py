"""Sinh 4 kịch bản synthetic deterministic (thuần, không chạm DB).

Bảo chứng:
- Deterministic: ``tx_hash`` = sha256(scenario_id, seq, seed) → cùng seed ra cùng
  dữ liệu, khác seed ra dữ liệu khác; không đụng độ PK (tx_hash, log_index).
- Toàn bộ transfer dùng USDT (stablecoin 1:1 USD) với amount là bội chẵn của
  $100k — ground truth KHÔNG phụ thuộc price join của Bài 2 (Bài 1 không biết giá).
- Ví trung gian của ③ và khách gửi vào nó là địa chỉ **không có trong seed list**
  (``synthetic_address``) — mô phỏng deposit address chưa có nhãn.
- Transfer ghi thẳng vào bảng ``transfers`` như dữ liệu thật; kịch bản chỉ được
  biết qua bảng ``scenario_transfers`` (Bài 2 không được biết row nào synthetic).
- ``block_time`` cùng thang thời gian với dữ liệu thật (contract §3.5): neo vào một
  block thật ``time_anchor = (block, block_time)`` rồi cộng 12s/block — đơn điệu theo
  ``block_number`` khi kịch bản nằm sau block neo, và đủ cho cửa sổ netflow 10 phút.
"""

from __future__ import annotations

import hashlib
import random
from dataclasses import dataclass, field

USDT_DECIMALS = 6
USDT_ADDRESS = "0xdac17f958d2ee523a2206206994597c13d831ec7"
ALERT_AMOUNT_USD = 5_000_000  # ≥ ngưỡng mặc định $1M của Bài 2
DEFAULT_START_BLOCK = 20_000_000
# block 20,000,000 của Ethereum mainnet (2024-06-01) — neo mặc định khi không có DB
DEFAULT_TIME_ANCHOR = (20_000_000, 1_717_281_407)
BLOCKS_PER_SCENARIO = 100
SECONDS_PER_BLOCK = 12
WINDOW_SECONDS = 600  # cửa sổ netflow 10 phút (tham số Bài 2)
# ③: lịch sử ví trung gian — 4 lần nhận rồi chuyển tiếp $100k vào hot wallet CEX trong ~2 phút,
# rồi quỹ chuyển $5M vào ví đó ở block +30 (sau khi đã đủ lịch sử)
DEPOSIT_FORWARDS = 4
DEPOSIT_FORWARD_USD = 100_000
INTERMEDIARY_LEG1_OFFSET = 30


@dataclass
class Scenario:
    scenario_id: str
    expected_flag: str
    rows: list[dict]
    tags: list[dict]
    netflow_windows: list[dict] | None = field(default=None)


@dataclass
class Roles:
    fund: str
    fund_internal: str
    cex: str
    other: str


TimeAnchor = tuple[int, int]


def block_time_at(block_number: int, anchor: TimeAnchor) -> int:
    anchor_block, anchor_time = anchor
    return anchor_time + (block_number - anchor_block) * SECONDS_PER_BLOCK


def synthetic_tx_hash(scenario_id: str, seq: int, seed: int) -> str:
    digest = hashlib.sha256(f"{scenario_id}:{seq}:{seed}".encode()).hexdigest()
    return "0x" + digest


def pick_roles(entries: list[dict]) -> Roles:
    """Chọn ví theo entity_type từ seed YAML (cố định, không phụ thuộc seed)."""
    fund_entries = [e for e in entries if e["entity_type"] == "FUND_MM"]
    cex_entries = [e for e in entries if e["entity_type"] == "CEX"]
    other_entries = [e for e in entries if e["entity_type"] == "OTHER"]
    if not fund_entries or not cex_entries or not other_entries:
        raise ValueError("seed list phải có ít nhất 1 ví FUND_MM, 1 CEX và 1 OTHER")
    fund = fund_entries[0]
    same_entity = [e for e in fund_entries[1:] if e["entity_name"] == fund["entity_name"]]
    fund_internal = same_entity[0] if same_entity else fund_entries[1]
    return Roles(
        fund=fund["address"],
        fund_internal=fund_internal["address"],
        cex=cex_entries[0]["address"],
        other=other_entries[0]["address"],
    )


def _usdt_row(
    scenario_id: str,
    seq: int,
    seed: int,
    block_number: int,
    from_address: str,
    to_address: str,
    amount_usd: int,
    anchor: TimeAnchor,
) -> dict:
    return {
        "tx_hash": synthetic_tx_hash(scenario_id, seq, seed),
        "log_index": 0,
        "block_number": block_number,
        "block_time": block_time_at(block_number, anchor),
        "from_address": from_address,
        "to_address": to_address,
        "token_symbol": "USDT",
        "token_address": USDT_ADDRESS,
        "amount_raw": str(amount_usd * 10**USDT_DECIMALS),
        "decimals": USDT_DECIMALS,
    }


def _tag(row: dict, expectation: str) -> dict:
    return {
        "tx_hash": row["tx_hash"],
        "log_index": row["log_index"],
        "expectation": expectation,
    }


def dump_direct(
    rng: random.Random, start_block: int, roles: Roles, seed: int, anchor: TimeAnchor
) -> Scenario:
    """① Nạp sàn trực tiếp $5M FUND_MM→CEX — Bài 2 PHẢI bắt (ALERT)."""
    row = _usdt_row(
        "dump_direct", 0, seed, start_block, roles.fund, roles.cex, ALERT_AMOUNT_USD, anchor
    )
    return Scenario(
        scenario_id="dump_direct",
        expected_flag="ALERT",
        rows=[row],
        tags=[_tag(row, "ALERT")],
    )


def internal_transfer(
    rng: random.Random, start_block: int, roles: Roles, seed: int, anchor: TimeAnchor
) -> Scenario:
    """② Chuyển nội bộ cùng quỹ — Bài 2 PHẢI loại (MUST_FILTER)."""
    row = _usdt_row(
        "internal_transfer",
        0,
        seed,
        start_block,
        roles.fund,
        roles.fund_internal,
        ALERT_AMOUNT_USD,
        anchor,
    )
    return Scenario(
        scenario_id="internal_transfer",
        expected_flag="MUST_FILTER",
        rows=[row],
        tags=[_tag(row, "MUST_FILTER")],
    )


def synthetic_address(label: str, seed: int) -> str:
    """Địa chỉ không có trong seed list (ví không nhãn) — deterministic theo (label, seed)."""
    return "0x" + hashlib.sha256(f"address:{label}:{seed}".encode()).hexdigest()[:40]


def dump_via_intermediary(
    rng: random.Random, start_block: int, roles: Roles, seed: int, anchor: TimeAnchor
) -> Scenario:
    """③ Dump qua ví trung gian **không nhãn** X: FUND_MM → X → CEX.

    Trước đó X có lịch sử của một ví nạp sàn (deposit address): nhận tiền từ
    ``DEPOSIT_FORWARDS`` khách khác nhau rồi chuyển tiếp ngay vào hot wallet của **một**
    sàn — đủ để heuristic deposit của Bài 2 (≥ N lần trong T giờ) gán X = CEX trước khi
    quỹ chuyển $5M vào X. Bài 1 không biết N/T của Bài 2: số lần chuyển tiếp chọn dư.
    Đích: leg1 FUND_MM → X = ALERT; leg2 X → hot wallet cùng sàn = không alert.
    """
    intermediary = synthetic_address("intermediary", seed)
    rows: list[dict] = []
    tags: list[dict] = []
    for i in range(DEPOSIT_FORWARDS):
        customer = synthetic_address(f"customer-{i}", seed)
        inbound = _usdt_row(
            "dump_via_intermediary",
            2 + 2 * i,
            seed,
            start_block + 3 * i,
            customer,
            intermediary,
            DEPOSIT_FORWARD_USD,
            anchor,
        )
        forward = _usdt_row(
            "dump_via_intermediary",
            3 + 2 * i,
            seed,
            start_block + 3 * i + 1,
            intermediary,
            roles.cex,
            DEPOSIT_FORWARD_USD,
            anchor,
        )
        rows += [inbound, forward]
        tags += [_tag(inbound, "DEPOSIT_HISTORY"), _tag(forward, "DEPOSIT_HISTORY")]
    offset_leg2 = 5 + rng.randrange(0, 4)  # random hóa nhẹ vị trí, trong cửa sổ kịch bản
    leg1 = _usdt_row(
        "dump_via_intermediary",
        0,
        seed,
        start_block + INTERMEDIARY_LEG1_OFFSET,
        roles.fund,
        intermediary,
        ALERT_AMOUNT_USD,
        anchor,
    )
    leg2 = _usdt_row(
        "dump_via_intermediary",
        1,
        seed,
        start_block + INTERMEDIARY_LEG1_OFFSET + offset_leg2,
        intermediary,
        roles.cex,
        ALERT_AMOUNT_USD,
        anchor,
    )
    return Scenario(
        scenario_id="dump_via_intermediary",
        expected_flag="ALERT",
        rows=[*rows, leg1, leg2],
        tags=[*tags, _tag(leg1, "ALERT"), _tag(leg2, "NO_ALERT")],
    )


def mixed_flow(
    rng: random.Random, start_block: int, roles: Roles, seed: int, anchor: TimeAnchor
) -> Scenario:
    """④ Inflow+outflow hỗn hợp qua ≥2 cửa sổ 10 phút — kiểm NetFlow (Problem 2).

    W1 (offset block 0, 2  → block_time t, t+24s):  in $2M (CEX→fund), out $0.5M
    W2 (offset block 55, 57 → block_time t+660s, t+684s): in $0.3M, out $1.5M (fund→CEX)
    """
    offsets = (0, 2, 55, 57)
    w1_in = _usdt_row(
        "mixed_flow", 0, seed, start_block + offsets[0], roles.cex, roles.fund, 2_000_000, anchor
    )
    w1_out = _usdt_row(
        "mixed_flow", 1, seed, start_block + offsets[1], roles.fund, roles.other, 500_000, anchor
    )
    w2_in = _usdt_row(
        "mixed_flow", 2, seed, start_block + offsets[2], roles.other, roles.fund, 300_000, anchor
    )
    w2_out = _usdt_row(
        "mixed_flow", 3, seed, start_block + offsets[3], roles.fund, roles.cex, 1_500_000, anchor
    )
    window_start = w1_in["block_time"]
    netflow_windows = [
        {
            "window_index": 1,
            "from_block_time": window_start,
            "to_block_time": window_start + WINDOW_SECONDS - 1,
            "inflow_usd": 2_000_000,
            "outflow_usd": 500_000,
            "netflow_usd": 1_500_000,
        },
        {
            "window_index": 2,
            "from_block_time": window_start + WINDOW_SECONDS,
            "to_block_time": window_start + 2 * WINDOW_SECONDS - 1,
            "inflow_usd": 300_000,
            "outflow_usd": 1_500_000,
            "netflow_usd": -1_200_000,
        },
    ]
    return Scenario(
        scenario_id="mixed_flow",
        expected_flag="NETFLOW",
        rows=[w1_in, w1_out, w2_in, w2_out],
        tags=[
            _tag(w1_in, "NETFLOW_IN"),
            _tag(w1_out, "NETFLOW_OUT"),
            _tag(w2_in, "NETFLOW_IN"),
            _tag(w2_out, "NETFLOW_OUT"),
        ],
        netflow_windows=netflow_windows,
    )


SCENARIO_SPECS = (dump_direct, internal_transfer, dump_via_intermediary, mixed_flow)


def build_scenarios(
    seed: int,
    start_block: int,
    entries: list[dict],
    time_anchor: TimeAnchor = DEFAULT_TIME_ANCHOR,
) -> list[Scenario]:
    """Sinh đủ 4 kịch bản, mỗi kịch bản chiếm một cửa sổ ``BLOCKS_PER_SCENARIO`` block;
    ``block_time`` neo theo ``time_anchor`` (block thật cuối cùng trước kịch bản)."""
    rng = random.Random(seed)
    roles = pick_roles(entries)
    scenarios: list[Scenario] = []
    block = start_block
    for spec in SCENARIO_SPECS:
        scenario = spec(rng, block, roles, seed, time_anchor)
        scenarios.append(scenario)
        block += BLOCKS_PER_SCENARIO
    return scenarios
