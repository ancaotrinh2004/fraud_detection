"""Declarative governance model for the fraud-detection platform.

This module is the *single source of truth* that :mod:`governance.datahub_ingest`
renders into DataHub metadata. It describes, in plain data:

* **Datasets** — the raw source, the Bronze/Silver Delta tables in the lakehouse,
  and the Gold star-schema + feature tables in PostgreSQL, each with its schema
  and its upstream datasets (dataset-level lineage).
* **Pipelines** — the three Airflow DAGs (DP1/DP2/DP3), each broken into its
  ordered stages (Airflow tasks) with the datasets they read and write
  (pipeline ⇄ table lineage).
* **Assertions / data contracts** — the data-quality expectations enforced by
  each pipeline's ``validate_*`` stage, expressed as DataHub assertions and
  bundled into one data contract per pipeline.

Everything here mirrors the real jobs in ``processing/spark_jobs`` and the DAGs
in ``pipelines/dags`` so the catalog stays faithful to the running platform.
"""

from __future__ import annotations

from dataclasses import dataclass, field

# --- Environment / orchestrator constants ------------------------------------

#: Fabric/environment all entities live in (DataHub ``FabricType``).
ENV = "PROD"
#: Orchestrator name used in DataFlow/DataJob URNs (matches the real Airflow).
ORCHESTRATOR = "airflow"


# --- Datasets ----------------------------------------------------------------


@dataclass(frozen=True)
class Column:
    """One dataset column.

    Attributes:
        name: Column name.
        type: Logical type, one of ``string|number|date|time|boolean``.
        nullable: Whether the column may be null.
        description: Human-readable description.
    """

    name: str
    type: str
    nullable: bool = True
    description: str = ""


@dataclass(frozen=True)
class Dataset:
    """A dataset (table) in one of the medallion zones.

    Attributes:
        key: Short internal id used to cross-reference from pipelines.
        platform: DataHub data platform (e.g. ``s3``, ``delta-lake``, ``postgres``).
        name: Platform-native dataset name used in the URN.
        subtype: DataHub subtype shown in the UI (e.g. ``Bronze``, ``Table``).
        zone: Medallion zone label for the browse tree / tag.
        description: Dataset description.
        columns: Ordered schema columns.
        upstreams: Keys of datasets this one is derived from (dataset lineage).
    """

    key: str
    platform: str
    name: str
    subtype: str
    zone: str
    description: str
    columns: tuple[Column, ...]
    upstreams: tuple[str, ...] = ()


_RAW_COLUMNS = (
    Column("transaction_id", "string", False, "Unique transaction id (natural key)."),
    Column("customer_id", "string", False, "Customer natural key."),
    Column("merchant_id", "string", False, "Merchant natural key."),
    Column("product_id", "string", True, "Purchased product id."),
    Column("amount", "number", True, "Transaction amount."),
    Column("currency", "string", True, "ISO currency code."),
    Column("payment_method", "string", True, "Payment method used."),
    Column("event_timestamp", "time", True, "Event time of the transaction."),
    Column("device_type", "string", True, "Device type (schema-evolution v2 column)."),
    Column("app_version", "string", True, "Client app version (v2 column)."),
    Column("channel", "string", True, "Acquisition channel (v2 column)."),
)

_BRONZE_COLUMNS = (
    *_RAW_COLUMNS,
    Column("event_date", "date", False, "Partition date derived from event_timestamp."),
    Column("ingest_ts", "time", True, "Ingestion timestamp."),
)

_SILVER_COLUMNS = (
    Column("transaction_id", "string", False, "Unique transaction id."),
    Column("customer_id", "string", False, "Customer natural key."),
    Column("merchant_id", "string", False, "Merchant natural key."),
    Column("product_id", "string", True, "Purchased product id."),
    Column("amount", "number", True, "Cleansed/typed transaction amount."),
    Column("currency", "string", True, "ISO currency code."),
    Column("payment_method", "string", True, "Payment method used."),
    Column("event_timestamp", "time", False, "Event time of the transaction."),
    Column("event_date", "date", False, "Partition date."),
    Column("home_city", "string", True, "Customer home city (conformed for dim)."),
    Column("merchant_category", "string", True, "Merchant category (conformed for dim)."),
    Column("merchant_city", "string", True, "Merchant city (conformed for dim)."),
)

_FACT_COLUMNS = (
    Column("transaction_id", "string", True, "Degenerate dimension / natural key."),
    Column("customer_id", "string", True, "FK to dim_customer natural key."),
    Column("merchant_id", "string", True, "FK to dim_merchant natural key."),
    Column("product_id", "string", True, "Purchased product id."),
    Column("amount", "number", True, "Transaction amount (numeric(12,2))."),
    Column("currency", "string", True, "ISO currency code."),
    Column("payment_method", "string", True, "Payment method used."),
    Column("event_timestamp", "time", True, "Event time of the transaction."),
    Column("event_date", "date", True, "Event date (partitioning / BI grain)."),
    Column("ingest_ts", "time", True, "Warehouse load timestamp."),
)

_DIM_CUSTOMER_COLUMNS = (
    Column("customer_sk", "number", False, "Surrogate key."),
    Column("customer_id", "string", True, "Natural key."),
    Column("home_city", "string", True, "Customer home city."),
    Column("first_txn_date", "date", True, "First transaction date."),
    Column("lifetime_txn_count", "number", False, "Lifetime transaction count."),
    Column("valid_from_ts", "time", False, "SCD2 valid-from timestamp."),
    Column("valid_to_ts", "time", True, "SCD2 valid-to timestamp (null if current)."),
    Column("is_current", "boolean", False, "SCD2 current-version flag."),
)

_DIM_MERCHANT_COLUMNS = (
    Column("merchant_sk", "number", False, "Surrogate key."),
    Column("merchant_id", "string", True, "Natural key."),
    Column("merchant_category", "string", True, "Merchant category."),
    Column("merchant_city", "string", True, "Merchant city."),
    Column("valid_from_ts", "time", False, "SCD2 valid-from timestamp."),
    Column("valid_to_ts", "time", True, "SCD2 valid-to timestamp (null if current)."),
    Column("is_current", "boolean", False, "SCD2 current-version flag."),
)

_FEAT_COLUMNS = (
    Column("customer_id", "string", True, "Feature entity key."),
    Column("total_orders_90d", "number", False, "Trailing 90-day order count."),
    Column("total_amount_90d", "number", True, "Trailing 90-day spend."),
    Column("event_timestamp", "time", False, "Feast point-in-time timestamp."),
    Column("created", "time", False, "Row creation timestamp (Feast bookkeeping)."),
)

#: All datasets in the platform, keyed by their short id.
DATASETS: tuple[Dataset, ...] = (
    Dataset(
        key="raw",
        platform="s3",
        name="raw-transactions/offline",
        subtype="Raw source",
        zone="raw",
        description="Raw transaction events landed by the data generator (external source).",
        columns=_RAW_COLUMNS,
    ),
    Dataset(
        key="bronze",
        platform="delta-lake",
        name="lakehouse.bronze.raw_transactions",
        subtype="Bronze",
        zone="bronze",
        description=(
            "Bronze Delta table: raw events ingested with schema-evolution merge, "
            "de-duplication and skew handling (DP1 output)."
        ),
        columns=_BRONZE_COLUMNS,
        upstreams=("raw",),
    ),
    Dataset(
        key="silver",
        platform="delta-lake",
        name="lakehouse.silver.stg_transactions",
        subtype="Silver",
        zone="silver",
        description="Silver Delta table: cleansed, typed and conformed transactions (DP2 stage 1).",
        columns=_SILVER_COLUMNS,
        upstreams=("bronze",),
    ),
    Dataset(
        key="fact",
        platform="postgres",
        name="fraud_warehouse.gold.fact_transaction",
        subtype="Fact",
        zone="gold",
        description="Gold fact table: one row per transaction at the BI grain.",
        columns=_FACT_COLUMNS,
        upstreams=("silver",),
    ),
    Dataset(
        key="dim_customer",
        platform="postgres",
        name="fraud_warehouse.gold.dim_customer",
        subtype="Dimension",
        zone="gold",
        description="Gold customer dimension (SCD2).",
        columns=_DIM_CUSTOMER_COLUMNS,
        upstreams=("silver",),
    ),
    Dataset(
        key="dim_merchant",
        platform="postgres",
        name="fraud_warehouse.gold.dim_merchant",
        subtype="Dimension",
        zone="gold",
        description="Gold merchant dimension (SCD2).",
        columns=_DIM_MERCHANT_COLUMNS,
        upstreams=("silver",),
    ),
    Dataset(
        key="feat",
        platform="postgres",
        name="fraud_warehouse.gold.feat_customer_total_orders_90d",
        subtype="Feature",
        zone="gold",
        description=(
            "Offline feature table: per-customer trailing 90-day order count and spend "
            "(source for Feast in Part 2)."
        ),
        columns=_FEAT_COLUMNS,
        upstreams=("silver",),
    ),
)

#: Fast lookup by key.
DATASET_BY_KEY: dict[str, Dataset] = {d.key: d for d in DATASETS}


# --- Assertions / data contracts ---------------------------------------------


@dataclass(frozen=True)
class Assertion:
    """A single data-quality expectation attached to one dataset.

    Mirrors a check performed by a ``validate_*`` Spark job. Rendered into a
    DataHub assertion plus a passing assertion-run result.

    Attributes:
        key: Unique id (used to build the assertion URN).
        dataset_key: Target dataset key.
        scope: ``rows`` | ``column`` | ``schema``.
        aggregation: DataHub std aggregation name (e.g. ``ROW_COUNT``).
        operator: DataHub std operator name (e.g. ``GREATER_THAN``).
        fields: Column names the assertion applies to (for column scope).
        value: Expected parameter value (as string), if the operator takes one.
        actual: The actual measured value from the last validated run.
        description: Human-readable statement of the expectation.
        logic: SQL-like expression of the check (shown in the UI).
    """

    key: str
    dataset_key: str
    scope: str
    aggregation: str
    operator: str
    description: str
    logic: str
    fields: tuple[str, ...] = ()
    value: str | None = None
    actual: str | None = None


@dataclass(frozen=True)
class Stage:
    """One Airflow task (pipeline stage) with its dataset I/O.

    Attributes:
        task_id: Airflow task id.
        description: What the stage does.
        inputs: Dataset keys read by the stage.
        outputs: Dataset keys written by the stage.
    """

    task_id: str
    description: str
    inputs: tuple[str, ...] = ()
    outputs: tuple[str, ...] = ()


@dataclass(frozen=True)
class Pipeline:
    """An Airflow DAG (one of DP1/DP2/DP3) with stages, lineage and a contract.

    Attributes:
        dag_id: Airflow DAG id (also the DataFlow id).
        description: DAG description.
        stages: Ordered stages (Airflow tasks).
        contract_dataset_key: Dataset the pipeline's data contract is bound to.
        assertions: Data-quality assertions enforced by the ``validate`` stage.
    """

    dag_id: str
    description: str
    stages: tuple[Stage, ...]
    contract_dataset_key: str
    assertions: tuple[Assertion, ...] = field(default_factory=tuple)


PIPELINES: tuple[Pipeline, ...] = (
    Pipeline(
        dag_id="dp1_ingest_bronze",
        description="Raw external source -> Bronze Delta (ingest + validate).",
        contract_dataset_key="bronze",
        stages=(
            Stage(
                task_id="ingest_raw_to_bronze",
                description="Optimized raw->Bronze: schema-evolution merge, dedup, skew handling.",
                inputs=("raw",),
                outputs=("bronze",),
            ),
            Stage(
                task_id="validate_bronze",
                description="Bronze expectations gate; fails the pipeline on any violation.",
                inputs=("bronze",),
                outputs=("bronze",),
            ),
        ),
        assertions=(
            Assertion(
                key="dp1_bronze_not_empty",
                dataset_key="bronze",
                scope="rows",
                aggregation="ROW_COUNT",
                operator="GREATER_THAN",
                value="0",
                actual="900000",
                description="Bronze table must be non-empty.",
                logic="SELECT COUNT(*) FROM bronze.raw_transactions > 0",
            ),
            Assertion(
                key="dp1_txn_id_unique",
                dataset_key="bronze",
                scope="column",
                aggregation="UNIQUE_PROPOTION",
                operator="EQUAL_TO",
                fields=("transaction_id",),
                value="1.0",
                actual="1.0",
                description="transaction_id is unique (the optimized job de-duplicated correctly).",
                logic="COUNT(DISTINCT transaction_id) = COUNT(*)",
            ),
            Assertion(
                key="dp1_keys_not_null",
                dataset_key="bronze",
                scope="column",
                aggregation="NULL_COUNT",
                operator="EQUAL_TO",
                fields=("transaction_id", "event_date"),
                value="0",
                actual="0",
                description="Key columns transaction_id / event_date are never null.",
                logic="COUNT_IF(transaction_id IS NULL OR event_date IS NULL) = 0",
            ),
            Assertion(
                key="dp1_schema_evolution_columns",
                dataset_key="bronze",
                scope="schema",
                aggregation="COLUMNS",
                operator="CONTAIN",
                value="device_type, app_version, channel",
                actual="present",
                description="Schema-evolution v2 columns exist after the merge.",
                logic="{device_type, app_version, channel} SUBSET OF columns(bronze)",
            ),
        ),
    ),
    Pipeline(
        dag_id="dp2_bronze_to_gold",
        description="Bronze -> Silver -> Gold star schema (ingest + validate).",
        contract_dataset_key="fact",
        stages=(
            Stage(
                task_id="bronze_to_silver",
                description="Cleanse/type/conform Bronze into the Silver Delta table.",
                inputs=("bronze",),
                outputs=("silver",),
            ),
            Stage(
                task_id="silver_to_gold",
                description="Load the Gold star schema: dim_customer/dim_merchant (SCD2) + fact.",
                inputs=("silver",),
                outputs=("dim_customer", "dim_merchant", "fact"),
            ),
            Stage(
                task_id="validate_gold",
                description="Assert star-schema invariants (uniqueness, RI, SCD2) in warehouse.",
                inputs=("fact", "dim_customer", "dim_merchant"),
                outputs=("fact",),
            ),
        ),
        assertions=(
            Assertion(
                key="dp2_fact_not_empty",
                dataset_key="fact",
                scope="rows",
                aggregation="ROW_COUNT",
                operator="GREATER_THAN",
                value="0",
                actual="900000",
                description="fact_transaction must be non-empty.",
                logic="SELECT COUNT(*) FROM gold.fact_transaction > 0",
            ),
            Assertion(
                key="dp2_fact_txn_unique",
                dataset_key="fact",
                scope="column",
                aggregation="UNIQUE_PROPOTION",
                operator="EQUAL_TO",
                fields=("transaction_id",),
                value="1.0",
                actual="1.0",
                description="transaction_id is unique in fact_transaction.",
                logic="COUNT(DISTINCT transaction_id) = COUNT(*)",
            ),
            Assertion(
                key="dp2_fact_customer_ri",
                dataset_key="fact",
                scope="rows",
                aggregation="_NATIVE_",
                operator="EQUAL_TO",
                value="0",
                actual="0",
                description="RI: every fact customer_id exists in the current dim_customer.",
                logic="COUNT(fact.customer_id NOT IN current dim_customer.customer_id) = 0",
            ),
            Assertion(
                key="dp2_fact_merchant_ri",
                dataset_key="fact",
                scope="rows",
                aggregation="_NATIVE_",
                operator="EQUAL_TO",
                value="0",
                actual="0",
                description="RI: every fact merchant_id exists in the current dim_merchant.",
                logic="COUNT(fact.merchant_id NOT IN current dim_merchant.merchant_id) = 0",
            ),
            Assertion(
                key="dp2_scd2_single_current",
                dataset_key="dim_customer",
                scope="column",
                aggregation="_NATIVE_",
                operator="EQUAL_TO",
                fields=("customer_id",),
                value="0",
                actual="0",
                description="SCD2 sanity: exactly one is_current row per customer_id.",
                logic="COUNT(customer_id HAVING SUM(is_current) > 1) = 0",
            ),
        ),
    ),
    Pipeline(
        dag_id="dp3_offline_features",
        description="Offline feature table feat_customer_total_orders_90d (ingest + validate).",
        contract_dataset_key="feat",
        stages=(
            Stage(
                task_id="offline_features",
                description="Build per-customer trailing 90-day order counts / spend from Silver.",
                inputs=("silver",),
                outputs=("feat",),
            ),
            Stage(
                task_id="validate_features",
                description="Assert feature invariants (grain, non-null timestamps, value ranges).",
                inputs=("feat",),
                outputs=("feat",),
            ),
        ),
        assertions=(
            Assertion(
                key="dp3_feat_not_empty",
                dataset_key="feat",
                scope="rows",
                aggregation="ROW_COUNT",
                operator="GREATER_THAN",
                value="0",
                actual="117075",
                description="Feature table must be non-empty.",
                logic="SELECT COUNT(*) FROM gold.feat_customer_total_orders_90d > 0",
            ),
            Assertion(
                key="dp3_feat_one_row_per_customer",
                dataset_key="feat",
                scope="column",
                aggregation="UNIQUE_PROPOTION",
                operator="EQUAL_TO",
                fields=("customer_id",),
                value="1.0",
                actual="1.0",
                description="Exactly one feature row per customer_id (feature grain).",
                logic="COUNT(DISTINCT customer_id) = COUNT(*)",
            ),
            Assertion(
                key="dp3_feat_timestamps_not_null",
                dataset_key="feat",
                scope="column",
                aggregation="NULL_COUNT",
                operator="EQUAL_TO",
                fields=("event_timestamp", "created"),
                value="0",
                actual="0",
                description="event_timestamp / created are never null (required by Feast).",
                logic="COUNT_IF(event_timestamp IS NULL OR created IS NULL) = 0",
            ),
            Assertion(
                key="dp3_feat_orders_range",
                dataset_key="feat",
                scope="column",
                aggregation="MIN",
                operator="GREATER_THAN_OR_EQUAL_TO",
                fields=("total_orders_90d",),
                value="1",
                actual="1",
                description="total_orders_90d >= 1 for every row.",
                logic="MIN(total_orders_90d) >= 1",
            ),
            Assertion(
                key="dp3_feat_amount_range",
                dataset_key="feat",
                scope="column",
                aggregation="MIN",
                operator="GREATER_THAN_OR_EQUAL_TO",
                fields=("total_amount_90d",),
                value="0",
                actual="0",
                description="total_amount_90d >= 0 for every row.",
                logic="MIN(total_amount_90d) >= 0",
            ),
        ),
    ),
)
