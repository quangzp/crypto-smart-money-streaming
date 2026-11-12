"""Label registry v2 (T3.3a, AD10): heuristic deposit address + SCD2 theo event-time + enrich as-of.

AC liên quan: label đổi → version mới, bản cũ tra lại được theo event-time; deposit address có
nhãn của sàn mà nó chuyển tiếp tới, từ thời điểm đạt ngưỡng (không nhìn trước).
"""

from __future__ import annotations

from dataclasses import replace

import pytest
import yaml

from smplatform.batch.registry.heuristic import deposit_labels
from smplatform.batch.registry.job import refresh_registry, scd2_merge
from smplatform.rules.schema import load_config
from smplatform.rules.transform import enrich

HOT_BINANCE = "0x" + "b1" * 20
HOT_COINBASE = "0x" + "c1" * 20
FUND = "0x" + "f1" * 20
HOUR = 3600
T0 = 1_791_000_000


def _addr(tag: int) -> str:
    return "0x" + f"{tag:040x}"


def _label_at(rows: list[dict], address: str, ts: int) -> dict | None:
    """Tra nhãn có hiệu lực tại event-time ``ts`` (như as-of join)."""
    for row in rows:
        valid_to = row["valid_to_ts"]
        in_range = row["valid_from_ts"] <= ts and (valid_to is None or ts < valid_to)
        if row["address"] == address and in_range:
            return row
    return None


def _want(address, key="Binance", etype="CEX", source="seed", valid_from=0, confidence=1.0):
    return {
        "address": address,
        "entity_key": key,
        "entity_name": key,
        "entity_type": etype,
        "label_source": source,
        "confidence": confidence,
        "source_label": None,
        "source_tag": None,
        "valid_from_ts": valid_from,
    }


# ------------------------------------------------------------------ SCD2 (thuần, không Spark)


def test_scd2_new_labels_start_at_version_1() -> None:
    deposit = _addr(1)  # sort trước HOT_BINANCE theo địa chỉ
    rows = scd2_merge(
        [], [_want(HOT_BINANCE), _want(deposit, source="deposit_heuristic", valid_from=T0)], T0
    )
    assert [
        (r["address"], r["label_version"], r["valid_from_ts"], r["is_current"]) for r in rows
    ] == [
        (deposit, 1, T0, True),
        (HOT_BINANCE, 1, 0, True),
    ]
    assert all(r["valid_to_ts"] is None for r in rows)


def test_scd2_rerun_with_same_labels_changes_nothing() -> None:
    desired = [_want(HOT_BINANCE), _want(_addr(1), source="deposit_heuristic", valid_from=T0)]
    first = scd2_merge([], desired, T0)
    assert scd2_merge(first, desired, T0 + 999) == first


def test_scd2_label_change_creates_version_and_old_one_stays_queryable() -> None:
    first = scd2_merge([], [_want(HOT_BINANCE, key="Binance")], T0)
    second = scd2_merge(first, [_want(HOT_BINANCE, key="Binance US")], T0 + 10 * HOUR)
    versions = [r for r in second if r["address"] == HOT_BINANCE]
    assert [(r["label_version"], r["entity_key"], r["is_current"]) for r in versions] == [
        (1, "Binance", False),
        (2, "Binance US", True),
    ]
    assert versions[0]["valid_to_ts"] == versions[1]["valid_from_ts"] == T0 + 10 * HOUR
    assert _label_at(second, HOT_BINANCE, T0)["entity_key"] == "Binance", (
        "bản cũ tra theo event-time"
    )
    assert _label_at(second, HOT_BINANCE, T0 + 11 * HOUR)["entity_key"] == "Binance US"


def test_scd2_confidence_updates_in_place_without_new_version() -> None:
    dep = _addr(1)
    first = scd2_merge(
        [], [_want(dep, source="deposit_heuristic", valid_from=T0, confidence=0.5)], T0
    )
    second = scd2_merge(
        first, [_want(dep, source="deposit_heuristic", valid_from=T0, confidence=1.0)], T0 + HOUR
    )
    assert len(second) == 1 and second[0]["label_version"] == 1 and second[0]["confidence"] == 1.0


def test_scd2_removed_address_is_closed_and_can_return_later() -> None:
    first = scd2_merge([], [_want(HOT_BINANCE)], T0)
    removed = scd2_merge(first, [], T0 + HOUR)
    assert removed[0]["is_current"] is False and removed[0]["valid_to_ts"] == T0 + HOUR
    back = scd2_merge(removed, [_want(HOT_BINANCE)], T0 + 2 * HOUR)
    assert [(r["label_version"], r["is_current"]) for r in back] == [(1, False), (2, True)]
    assert back[1]["valid_from_ts"] >= T0 + HOUR, "không mở lại khoảng đã đóng"


# ------------------------------------------------------------------ heuristic (Spark)


def _silver(spark, rows: list[tuple[str, str, int]]):
    return spark.createDataFrame(
        [(f, t, ts, 100_000.0, "USDT", f"0x{i:064x}", 0) for i, (f, t, ts) in enumerate(rows)],
        "from_address string, to_address string, block_time long, value_usd double,"
        " token_symbol string, tx_hash string, log_index long",
    )


def _base(spark):
    return spark.createDataFrame(
        [
            (HOT_BINANCE, "Binance", "Binance 14", "CEX"),
            (HOT_COINBASE, "Coinbase", "Coinbase 10", "CEX"),
            (FUND, "Jump Trading", "Jump Trading", "FUND_MM"),
        ],
        "address string, entity_key string, entity_name string, entity_type string",
    )


def _deposit_scenario() -> list[tuple[str, str, int]]:
    good, few, slow, both, no_inbound = (_addr(i) for i in (1, 2, 3, 4, 6))
    rows = []
    for x in (good, few, slow, both):
        rows.append((_addr(100), x, T0 - HOUR))  # nhận từ bên ngoài trước
    rows += [(good, HOT_BINANCE, T0 + i * 600) for i in range(4)]  # 4 lần trong 30 phút
    rows += [(few, HOT_BINANCE, T0 + i * 600) for i in range(2)]  # chỉ 2 lần
    rows += [(slow, HOT_BINANCE, T0 + i * 30 * HOUR) for i in range(3)]  # 3 lần, cách 30h
    rows += [(both, HOT_BINANCE, T0 + i * 600) for i in range(3)]  # 3 lần Binance
    rows += [(both, HOT_COINBASE, T0 + i * 600) for i in range(3)]  # + 3 lần Coinbase ⇒ mơ hồ
    rows += [(no_inbound, HOT_BINANCE, T0 + i * 600) for i in range(3)]  # chưa từng nhận
    rows += [(FUND, HOT_BINANCE, T0 + i * 600) for i in range(5)]  # đã có nhãn gốc
    return rows


def test_deposit_heuristic_labels_only_clear_cases(spark) -> None:
    config = load_config("../config/gold.yaml")
    assert (config.deposit_min_forwards, config.deposit_window_hours) == (3, 24)
    found = {
        r["address"]: r.asDict()
        for r in deposit_labels(_silver(spark, _deposit_scenario()), _base(spark), config).collect()
    }
    assert set(found) == {_addr(1)}, "chỉ ví đủ ≥3 lần/24h, một sàn, đã nhận từ ngoài"
    good = found[_addr(1)]
    assert (good["entity_key"], good["entity_type"], good["label_source"]) == (
        "Binance",
        "CEX",
        "deposit_heuristic",
    )
    assert good["valid_from_ts"] == T0 + 2 * 600, "hiệu lực từ lần chuyển tiếp thứ 3"
    assert good["confidence"] == pytest.approx(4 / 6)


def test_refresh_registry_is_idempotent_and_enrich_is_as_of(spark, tmp_path) -> None:
    seed = tmp_path / "seed.yaml"
    seed.write_text(
        yaml.safe_dump(
            {
                "addresses": [
                    {"address": HOT_BINANCE, "entity_name": "Binance 14", "entity_type": "CEX"},
                    {"address": FUND, "entity_name": "Jump Trading", "entity_type": "FUND_MM"},
                ]
            }
        ),
        encoding="utf-8",
    )
    config = load_config("../config/gold.yaml")
    deposit = _addr(1)
    rows = [(_addr(100), deposit, T0 - HOUR)] + [
        (deposit, HOT_BINANCE, T0 + i * 600) for i in range(3)
    ]
    rows += [(FUND, deposit, T0 + 600), (FUND, deposit, T0 + 2 * HOUR)]  # trước / sau valid_from
    silver = _silver(spark, rows)
    gold = str(tmp_path / "gold")
    missing_manual = tmp_path / "none.yaml"

    registry, stats = refresh_registry(spark, silver, gold, config, seed, missing_manual)
    assert stats["registry_current"] == 3 and stats["registry_deposit"] == 1
    assert stats["registry_written"] == 1
    _, again = refresh_registry(spark, silver, gold, config, seed, missing_manual)
    assert again["registry_written"] == 0, "không đổi ⇒ không ghi version Delta mới"

    enriched = {
        r["block_time"]: r.asDict()
        for r in enrich(silver, registry).filter(f"from_address = '{FUND}'").collect()
    }
    assert enriched[T0 + 600]["to_entity_type"] is None, "trước valid_from: chưa là deposit"
    assert enriched[T0 + 2 * HOUR]["to_entity_type"] == "CEX"
    assert enriched[T0 + 2 * HOUR]["to_entity_key"] == "Binance"


def test_enrich_still_accepts_plain_label_list(spark) -> None:
    from smplatform.rules.schema import Label

    label = Label(HOT_BINANCE, "Binance 14", "CEX", "Binance", "binance", "Binance 14", 1)
    silver = _silver(spark, [(FUND, HOT_BINANCE, T0)])
    row = enrich(
        silver, [label, replace(label, address=FUND, entity_key="Jump", entity_type="FUND_MM")]
    ).first()
    assert (row["from_entity_key"], row["to_entity_key"]) == ("Jump", "Binance")
