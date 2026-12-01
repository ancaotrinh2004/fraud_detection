"""Great Expectations suites for the three data pipelines (DP1/DP2/DP3).

Each expectation is tagged with ``meta["assertion_key"]`` matching an assertion in
:mod:`governance.platform_model`, so the run results can be published to DataHub
against the same assertion URNs. Cross-table checks (referential integrity,
SCD2 single-current) are expressed as single-table GX expectations over derived
columns / filtered frames so they remain genuine GX validations.
"""

from __future__ import annotations

from dataclasses import dataclass, field

import great_expectations.expectations as gxe
import pandas as pd
from great_expectations.expectations.expectation import Expectation


@dataclass(frozen=True)
class CheckGroup:
    """One GX asset: a DataFrame plus the expectations to run against it.

    Attributes:
        name: Asset/suite name (unique within a pipeline).
        frame: The pandas DataFrame to validate.
        expectations: The GX expectations, each tagged with an ``assertion_key``.
    """

    name: str
    frame: pd.DataFrame
    expectations: list[Expectation] = field(default_factory=list)


def _meta(assertion_key: str, statement: str) -> dict[str, str]:
    """Build expectation metadata linking it to a governance assertion."""
    return {"assertion_key": assertion_key, "statement": statement}


def dp1_groups(bronze: pd.DataFrame) -> list[CheckGroup]:
    """Build the DP1 (Bronze) check group."""
    expectations = [
        gxe.ExpectTableRowCountToBeBetween(
            min_value=1, meta=_meta("dp1_bronze_not_empty", "Bronze must be non-empty.")
        ),
        gxe.ExpectColumnValuesToBeUnique(
            column="transaction_id",
            meta=_meta("dp1_txn_id_unique", "transaction_id is unique (dedup)."),
        ),
        gxe.ExpectColumnValuesToNotBeNull(
            column="transaction_id",
            meta=_meta("dp1_keys_not_null", "Key columns are never null."),
        ),
        gxe.ExpectColumnValuesToNotBeNull(
            column="event_date",
            meta=_meta("dp1_keys_not_null", "Key columns are never null."),
        ),
    ]
    for col in ("device_type", "app_version", "channel"):
        expectations.append(
            gxe.ExpectColumnToExist(
                column=col,
                meta=_meta(
                    "dp1_schema_evolution_columns", "Schema-evolution v2 columns present."
                ),
            )
        )
    return [CheckGroup(name="bronze_raw_transactions", frame=bronze, expectations=expectations)]


def dp2_groups(
    fact: pd.DataFrame, dim_customer: pd.DataFrame, dim_merchant: pd.DataFrame
) -> list[CheckGroup]:
    """Build the DP2 (Gold star-schema) check groups."""
    current_customers = set(dim_customer.loc[dim_customer["is_current"], "customer_id"])
    current_merchants = set(dim_merchant.loc[dim_merchant["is_current"], "merchant_id"])
    fact = fact.copy()
    fact["_customer_ri_ok"] = fact["customer_id"].isin(current_customers)
    fact["_merchant_ri_ok"] = fact["merchant_id"].isin(current_merchants)

    fact_expectations = [
        gxe.ExpectTableRowCountToBeBetween(
            min_value=1, meta=_meta("dp2_fact_not_empty", "fact_transaction non-empty.")
        ),
        gxe.ExpectColumnValuesToBeUnique(
            column="transaction_id",
            meta=_meta("dp2_fact_txn_unique", "transaction_id unique in fact."),
        ),
        gxe.ExpectColumnValuesToBeInSet(
            column="_customer_ri_ok",
            value_set=[True],
            meta=_meta("dp2_fact_customer_ri", "Every fact customer_id in current dim_customer."),
        ),
        gxe.ExpectColumnValuesToBeInSet(
            column="_merchant_ri_ok",
            value_set=[True],
            meta=_meta("dp2_fact_merchant_ri", "Every fact merchant_id in current dim_merchant."),
        ),
    ]
    # SCD2: at most one current version per natural key -> unique on current rows.
    dim_current = dim_customer.loc[dim_customer["is_current"]].copy()
    scd2_expectations = [
        gxe.ExpectColumnValuesToBeUnique(
            column="customer_id",
            meta=_meta("dp2_scd2_single_current", "Exactly one is_current row per customer_id."),
        )
    ]
    return [
        CheckGroup(name="gold_fact_transaction", frame=fact, expectations=fact_expectations),
        CheckGroup(
            name="gold_dim_customer_current", frame=dim_current, expectations=scd2_expectations
        ),
    ]


def dp3_groups(feat: pd.DataFrame) -> list[CheckGroup]:
    """Build the DP3 (offline feature table) check group."""
    expectations = [
        gxe.ExpectTableRowCountToBeBetween(
            min_value=1, meta=_meta("dp3_feat_not_empty", "Feature table non-empty.")
        ),
        gxe.ExpectColumnValuesToBeUnique(
            column="customer_id",
            meta=_meta("dp3_feat_one_row_per_customer", "One feature row per customer_id."),
        ),
        gxe.ExpectColumnValuesToNotBeNull(
            column="event_timestamp",
            meta=_meta("dp3_feat_timestamps_not_null", "event_timestamp / created not null."),
        ),
        gxe.ExpectColumnValuesToNotBeNull(
            column="created",
            meta=_meta("dp3_feat_timestamps_not_null", "event_timestamp / created not null."),
        ),
        gxe.ExpectColumnMinToBeBetween(
            column="total_orders_90d",
            min_value=1,
            meta=_meta("dp3_feat_orders_range", "total_orders_90d >= 1."),
        ),
        gxe.ExpectColumnMinToBeBetween(
            column="total_amount_90d",
            min_value=0,
            meta=_meta("dp3_feat_amount_range", "total_amount_90d >= 0."),
        ),
    ]
    return [
        CheckGroup(
            name="gold_feat_customer_total_orders_90d", frame=feat, expectations=expectations
        )
    ]
