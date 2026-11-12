"""GE validation suite cho gold (T2.4 AC: "GE bắt được fixture lỗi").

Dùng Great Expectations 1.x (ephemeral context + ValidationDefinition.run)
trên pandas path: gold đọc bằng delta-rs → to_pandas (scale skeleton đủ nhỏ,
không cần JVM khi validate). Expectations trả ``ExpectationSuiteValidationResult``
— ``success=False`` ⇒ fail test/CI.

Suite (chi tiết: docs/design/gold.md §3):
- g_alerts: key non-null + unique, phía FUND_MM/CEX, value ≥ threshold,
  from ≠ to entity, severity + signal_state trong enum; ``retract_reason`` non-null ⇔
  ``retracted`` và thuộc enum (T3.3c — cũng áp cho hai bảng netflow).
- g_netflow: key non-null + unique, netflow == inflow − outflow, window_minutes.
- g_netflow_by_token: như g_netflow + token trong whitelist.
- g_baseline (T3.3b): PK (entity_key, hour_of_day) unique, giờ 0–23, median/MAD ≥ 0, ngày ≥ 1.
"""

from __future__ import annotations

import great_expectations as gx
import great_expectations.expectations as gxe
from great_expectations.expectations.row_conditions import Column

SUITE_ALERTS = "g_alerts_suite"
SUITE_NETFLOW = "g_netflow_suite"
SUITE_NETFLOW_BY_TOKEN = "g_netflow_by_token_suite"
SUITE_BASELINE = "g_baseline_suite"

_ENTITY_TYPES = ("FUND_MM", "CEX", "OTHER")
_SEVERITIES = ("HIGH", "CRITICAL")
_SIGNAL_STATES = ("final", "retracted")  # gold không có provisional (gold.md §2.3)
_RETRACT_REASONS = (
    "source_missing",
    "label_changed",
    "same_entity",
    "not_cex_destination",
    "price_revised",
    "below_threshold",
    "no_transactions",
)
_TOKENS = ("ETH", "USDT", "USDC", "WBTC")


def _suite(name: str, expectations: list) -> list:
    """Expectation list — suite được tạo trong ephemeral context lúc run (GX 1.x)."""
    return expectations


def _key_expectations(keys: list[str]) -> list:
    not_null = [gxe.ExpectColumnValuesToNotBeNull(column=key, mostly=1.0) for key in keys]
    if len(keys) == 1:
        return not_null + [gxe.ExpectColumnValuesToBeUnique(column=keys[0])]
    return not_null + [gxe.ExpectCompoundColumnsToBeUnique(column_list=keys)]


def _in_set(column: str, values: tuple[str, ...]) -> gxe.ExpectColumnValuesToBeInSet:
    return gxe.ExpectColumnValuesToBeInSet(column=column, value_set=list(values))


def _retract_expectations() -> list:
    """``retract_reason`` có ⇔ ``retracted`` (T3.3c), giá trị trong enum."""
    return [
        gxe.ExpectColumnValuesToNotBeNull(
            column="retract_reason", row_condition=Column("signal_state") == "retracted"
        ),
        gxe.ExpectColumnValuesToBeNull(
            column="retract_reason", row_condition=Column("signal_state") == "final"
        ),
        _in_set("retract_reason", _RETRACT_REASONS),
    ]


def alert_suite() -> gx.ExpectationSuite:
    return _suite(
        SUITE_ALERTS,
        _key_expectations(["alert_id"])
        + [
            gxe.ExpectColumnValuesToBeInSet(column="from_entity_type", value_set=["FUND_MM"]),
            gxe.ExpectColumnValuesToBeInSet(column="to_entity_type", value_set=["CEX"]),
            gxe.ExpectColumnValuesToBeInSet(column="severity", value_set=list(_SEVERITIES)),
            gxe.ExpectColumnValuesToBeInSet(column="signal_state", value_set=list(_SIGNAL_STATES)),
            gxe.ExpectColumnValuesToBeInSet(column="token_symbol", value_set=list(_TOKENS)),
            gxe.ExpectColumnPairValuesAToBeGreaterThanB(
                column_A="value_usd",
                column_B="threshold_usd",
                or_equal=True,
            ),
            gxe.ExpectSelectColumnValuesToBeUniqueWithinRecord(
                column_list=["from_entity_key", "to_entity_key"]
            ),
            gxe.ExpectColumnValuesToNotMatchRegex(column="alert_id", regex=r"^$"),
        ]
        + _retract_expectations(),
    )


def netflow_suite(by_token: bool) -> gx.ExpectationSuite:
    keys = (
        ["entity_key", "token_symbol", "window_start_ts"]
        if by_token
        else [
            "entity_key",
            "window_start_ts",
        ]
    )
    expectations = _key_expectations(keys) + [
        # netflow phải đúng bằng inflow − outflow (cột phái sinh)
        gxe.ExpectColumnPairValuesToBeEqual(column_A="netflow_usd", column_B="netflow_delta"),
        gxe.ExpectColumnValuesToBeInSet(column="window_minutes", value_set=[10]),
        gxe.ExpectColumnValuesToBeInSet(column="signal_state", value_set=list(_SIGNAL_STATES)),
        *_retract_expectations(),
    ]
    if by_token:
        expectations.append(_in_set("token_symbol", _TOKENS))
        expectations.append(_in_set("entity_type", _ENTITY_TYPES))
    else:
        expectations.append(_in_set("entity_type", _ENTITY_TYPES))
    name = SUITE_NETFLOW_BY_TOKEN if by_token else SUITE_NETFLOW
    return _suite(name, expectations)


def baseline_suite() -> gx.ExpectationSuite:
    return _suite(
        SUITE_BASELINE,
        _key_expectations(["entity_key", "hour_of_day"])
        + [
            gxe.ExpectColumnValuesToBeBetween(column="hour_of_day", min_value=0, max_value=23),
            gxe.ExpectColumnValuesToBeBetween(column="median_usd", min_value=0),
            gxe.ExpectColumnValuesToBeBetween(column="mad_usd", min_value=0),
            gxe.ExpectColumnValuesToBeBetween(column="sample_days", min_value=1),
        ],
    )


def run_suite(pandas_df, expectations: list, suite_name: str):
    """Chạy 1 list expectation trên DataFrame pandas → result (`.success`, `.results`).

    Suite tạo trong ephemeral context (GX 1.x yêu cầu context khi tạo suite);
    context mới mỗi lần gọi nên không trùng tên resource.
    """
    context = gx.get_context(mode="ephemeral")
    suite = context.suites.add(gx.ExpectationSuite(name=suite_name))
    for expectation in expectations:
        suite.add_expectation(expectation)
    source = context.data_sources.add_pandas(f"gold_{suite_name}")
    asset = source.add_dataframe_asset(f"{suite_name}_asset")
    batch_definition = asset.add_batch_definition_whole_dataframe("whole")
    validation = context.validation_definitions.add(
        gx.ValidationDefinition(name=f"{suite_name}_vd", data=batch_definition, suite=suite)
    )
    return validation.run(batch_parameters={"dataframe": pandas_df})


def validate_gold_tables(
    alerts_df, netflow_df, netflow_by_token_df, baseline_df=None
) -> dict[str, object]:
    """Validate các bảng gold → dict {table: result}. Lỗi ⇒ success=False.

    ``baseline_df`` (T3.3b) tùy chọn: có thì thêm kết quả ``g_baseline``.
    """
    netflow_df = netflow_df.copy()
    netflow_df["netflow_delta"] = netflow_df["inflow_usd"] - netflow_df["outflow_usd"]
    by_token_df = netflow_by_token_df.copy()
    by_token_df["netflow_delta"] = by_token_df["inflow_usd"] - by_token_df["outflow_usd"]
    results = {
        "g_alerts": run_suite(alerts_df, alert_suite(), SUITE_ALERTS),
        "g_netflow": run_suite(netflow_df, netflow_suite(by_token=False), SUITE_NETFLOW),
        "g_netflow_by_token": run_suite(
            by_token_df, netflow_suite(by_token=True), SUITE_NETFLOW_BY_TOKEN
        ),
    }
    if baseline_df is not None:
        results["g_baseline"] = run_suite(baseline_df, baseline_suite(), SUITE_BASELINE)
    return results
