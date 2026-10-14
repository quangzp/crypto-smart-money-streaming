from __future__ import annotations

import hashlib
import random
from dataclasses import dataclass, field

USDT_DECIMALS = 6
USDT_ADDRESS = "0xdac17f958d2ee523a2206206994597c13d831ec7"
ALERT_AMOUNT_USD = 5_000_000
DEFAULT_START_BLOCK = 20_000_000
BLOCKS_PER_SCENARIO = 100
SECONDS_PER_BLOCK = 12
WINDOW_SECONDS = 600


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


def synthetic_tx_hash(scenario_id: str, seq: int, seed: int) -> str:
    digest = hashlib.sha256(f"{scenario_id}:{seq}:{seed}".encode()).hexdigest()
    return "0x" + digest


def pick_roles(entries: list[dict]) -> Roles:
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
) -> dict:
    return {
        "tx_hash": synthetic_tx_hash(scenario_id, seq, seed),
        "log_index": 0,
        "block_number": block_number,
        "block_time": block_number * SECONDS_PER_BLOCK,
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


def dump_direct(rng: random.Random, start_block: int, roles: Roles, seed: int) -> Scenario:
    row = _usdt_row("dump_direct", 0, seed, start_block, roles.fund, roles.cex, ALERT_AMOUNT_USD)
    return Scenario(
        scenario_id="dump_direct",
        expected_flag="ALERT",
        rows=[row],
        tags=[_tag(row, "ALERT")],
    )


def internal_transfer(rng: random.Random, start_block: int, roles: Roles, seed: int) -> Scenario:
    row = _usdt_row(
        "internal_transfer", 0, seed, start_block, roles.fund, roles.fund_internal, ALERT_AMOUNT_USD
    )
    return Scenario(
        scenario_id="internal_transfer",
        expected_flag="MUST_FILTER",
        rows=[row],
        tags=[_tag(row, "MUST_FILTER")],
    )


def dump_via_intermediary(
    rng: random.Random, start_block: int, roles: Roles, seed: int
) -> Scenario:
    offset_leg2 = 5 + rng.randrange(0, 4)
    leg1 = _usdt_row(
        "dump_via_intermediary", 0, seed, start_block, roles.fund, roles.other, ALERT_AMOUNT_USD
    )
    leg2 = _usdt_row(
        "dump_via_intermediary",
        1,
        seed,
        start_block + offset_leg2,
        roles.other,
        roles.cex,
        ALERT_AMOUNT_USD,
    )
    return Scenario(
        scenario_id="dump_via_intermediary",
        expected_flag="ALERT",
        rows=[leg1, leg2],
        tags=[_tag(leg1, "NO_ALERT"), _tag(leg2, "ALERT")],
    )


def mixed_flow(rng: random.Random, start_block: int, roles: Roles, seed: int) -> Scenario:
    offsets = (0, 2, 55, 57)
    w1_in = _usdt_row(
        "mixed_flow", 0, seed, start_block + offsets[0], roles.cex, roles.fund, 2_000_000
    )
    w1_out = _usdt_row(
        "mixed_flow", 1, seed, start_block + offsets[1], roles.fund, roles.other, 500_000
    )
    w2_in = _usdt_row(
        "mixed_flow", 2, seed, start_block + offsets[2], roles.other, roles.fund, 300_000
    )
    w2_out = _usdt_row(
        "mixed_flow", 3, seed, start_block + offsets[3], roles.fund, roles.cex, 1_500_000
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


def build_scenarios(seed: int, start_block: int, entries: list[dict]) -> list[Scenario]:
    rng = random.Random(seed)
    roles = pick_roles(entries)
    scenarios: list[Scenario] = []
    block = start_block
    for spec in SCENARIO_SPECS:
        scenario = spec(rng, block, roles, seed)
        scenarios.append(scenario)
        block += BLOCKS_PER_SCENARIO
    return scenarios
