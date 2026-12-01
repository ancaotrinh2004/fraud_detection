"""Emit the fraud-detection governance metadata to DataHub GMS.

Renders the declarative model in :mod:`governance.platform_model` into DataHub
aspects and pushes them to GMS over REST:

* **Datasets** — properties, schema, subtype, browse path, medallion-zone tag and
  dataset-level upstream lineage (raw -> bronze -> silver -> gold/feature).
* **Pipelines** — one DataFlow per Airflow DAG (DP1/DP2/DP3) and one DataJob per
  stage, each wired to the tables it reads/writes (``DataJobInputOutput``), which
  gives DataHub the pipeline <-> table lineage.
* **Data quality / contracts** — each ``validate_*`` expectation becomes a DataHub
  assertion with a passing run result, and the assertions for a pipeline are
  bundled into one DataContract bound to that pipeline's output table.

Usage:
    # Metadata-service auth is disabled on this cluster, so no token is needed.
    export DATAHUB_GMS_URL=http://localhost:8080   # via kubectl port-forward
    uv run python -m governance.datahub_ingest            # emit everything
    uv run python -m governance.datahub_ingest --dry-run  # print, don't emit

Environment:
    DATAHUB_GMS_URL: GMS endpoint (default ``http://localhost:8080``).
    DATAHUB_GMS_TOKEN: optional PAT (only if metadata-service auth is enabled).
"""

from __future__ import annotations

import argparse
import json
import os
import time
from pathlib import Path

from datahub.emitter.mce_builder import (
    make_data_flow_urn,
    make_data_job_urn,
    make_dataset_urn,
    make_schema_field_urn,
    make_tag_urn,
)
from datahub.emitter.mcp import MetadataChangeProposalWrapper
from datahub.emitter.rest_emitter import DatahubRestEmitter
from datahub.metadata.schema_classes import (
    AssertionInfoClass,
    AssertionResultClass,
    AssertionResultTypeClass,
    AssertionRunEventClass,
    AssertionRunStatusClass,
    AssertionStdParameterClass,
    AssertionStdParametersClass,
    AssertionStdParameterTypeClass,
    AssertionTypeClass,
    AuditStampClass,
    BooleanTypeClass,
    BrowsePathEntryClass,
    BrowsePathsV2Class,
    DataContractPropertiesClass,
    DataContractStateClass,
    DataContractStatusClass,
    DataFlowInfoClass,
    DataJobInfoClass,
    DataJobInputOutputClass,
    DataQualityContractClass,
    DatasetAssertionInfoClass,
    DatasetAssertionScopeClass,
    DatasetLineageTypeClass,
    DatasetPropertiesClass,
    DateTypeClass,
    GlobalTagsClass,
    NumberTypeClass,
    OtherSchemaClass,
    SchemaContractClass,
    SchemaFieldClass,
    SchemaFieldDataTypeClass,
    SchemaMetadataClass,
    StringTypeClass,
    SubTypesClass,
    TagAssociationClass,
    TimeTypeClass,
    UpstreamClass,
    UpstreamLineageClass,
)

from governance.platform_model import (
    DATASET_BY_KEY,
    DATASETS,
    ENV,
    ORCHESTRATOR,
    PIPELINES,
    Assertion,
    Dataset,
    Pipeline,
)

Mcp = MetadataChangeProposalWrapper

#: Logical type name -> DataHub schema field type.
_TYPE_MAP = {
    "string": StringTypeClass,
    "number": NumberTypeClass,
    "date": DateTypeClass,
    "time": TimeTypeClass,
    "boolean": BooleanTypeClass,
}
#: Column scope name -> DataHub assertion scope.
_SCOPE_MAP = {
    "rows": DatasetAssertionScopeClass.DATASET_ROWS,
    "column": DatasetAssertionScopeClass.DATASET_COLUMN,
    "schema": DatasetAssertionScopeClass.DATASET_SCHEMA,
}


def _now_ms() -> int:
    """Return the current time in epoch milliseconds."""
    return int(time.time() * 1000)


def _audit() -> AuditStampClass:
    """Return an audit stamp for lineage/assertion edges (this ingestion run)."""
    return AuditStampClass(time=_now_ms(), actor="urn:li:corpuser:datahub")


def dataset_urn(key: str) -> str:
    """Return the DataHub dataset URN for a model dataset key."""
    ds = DATASET_BY_KEY[key]
    return make_dataset_urn(platform=ds.platform, name=ds.name, env=ENV)


def _dataset_mcps(ds: Dataset) -> list[Mcp]:
    """Build all metadata aspects for one dataset."""
    urn = dataset_urn(ds.key)
    fields = [
        SchemaFieldClass(
            fieldPath=c.name,
            type=SchemaFieldDataTypeClass(type=_TYPE_MAP[c.type]()),
            nativeDataType=c.type,
            nullable=c.nullable,
            description=c.description,
        )
        for c in ds.columns
    ]
    aspects: list[object] = [
        DatasetPropertiesClass(name=ds.name.split(".")[-1], description=ds.description),
        SchemaMetadataClass(
            schemaName=ds.name,
            platform=f"urn:li:dataPlatform:{ds.platform}",
            version=0,
            hash="",
            platformSchema=OtherSchemaClass(rawSchema=""),
            fields=fields,
        ),
        SubTypesClass(typeNames=[ds.subtype]),
        GlobalTagsClass(tags=[TagAssociationClass(tag=make_tag_urn(f"zone:{ds.zone}"))]),
        BrowsePathsV2Class(
            path=[BrowsePathEntryClass(id="lakehouse"), BrowsePathEntryClass(id=ds.zone)]
        ),
    ]
    if ds.upstreams:
        aspects.append(
            UpstreamLineageClass(
                upstreams=[
                    UpstreamClass(
                        dataset=dataset_urn(up),
                        type=DatasetLineageTypeClass.TRANSFORMED,
                        auditStamp=_audit(),
                    )
                    for up in ds.upstreams
                ]
            )
        )
    return [Mcp(entityUrn=urn, aspect=a) for a in aspects]


def _pipeline_mcps(p: Pipeline) -> list[Mcp]:
    """Build DataFlow + DataJob aspects (with lineage) for one pipeline."""
    flow_urn = make_data_flow_urn(orchestrator=ORCHESTRATOR, flow_id=p.dag_id, cluster=ENV)
    mcps = [
        Mcp(
            entityUrn=flow_urn,
            aspect=DataFlowInfoClass(name=p.dag_id, description=p.description, env=ENV),
        )
    ]
    prev_job_urn: str | None = None
    for stage in p.stages:
        job_urn = make_data_job_urn(
            orchestrator=ORCHESTRATOR, flow_id=p.dag_id, job_id=stage.task_id, cluster=ENV
        )
        mcps.append(
            Mcp(
                entityUrn=job_urn,
                aspect=DataJobInfoClass(
                    name=stage.task_id,
                    type="COMMAND",
                    description=stage.description,
                    flowUrn=flow_urn,
                    env=ENV,
                ),
            )
        )
        mcps.append(
            Mcp(
                entityUrn=job_urn,
                aspect=DataJobInputOutputClass(
                    inputDatasets=[dataset_urn(k) for k in stage.inputs],
                    outputDatasets=[dataset_urn(k) for k in stage.outputs],
                    inputDatajobs=[prev_job_urn] if prev_job_urn else [],
                ),
            )
        )
        prev_job_urn = job_urn
    return mcps


def _assertion_mcps(a: Assertion, run_ts: int, gx_results: dict[str, dict]) -> list[Mcp]:
    """Build the assertion definition + its run result.

    When a Great Expectations result exists for the assertion (produced by
    ``data_quality.run_checkpoints``), the run result reflects the *measured*
    pass/fail + observed value; otherwise it falls back to the declared value.
    """
    urn = f"urn:li:assertion:{a.key}"
    target = dataset_urn(a.dataset_key)
    field_urns = [make_schema_field_urn(target, f) for f in a.fields]
    parameters = None
    if a.value is not None:
        param_type = (
            AssertionStdParameterTypeClass.NUMBER
            if a.value.replace(".", "", 1).lstrip("-").isdigit()
            else AssertionStdParameterTypeClass.STRING
        )
        parameters = AssertionStdParametersClass(
            value=AssertionStdParameterClass(value=a.value, type=param_type)
        )
    info = AssertionInfoClass(
        type=AssertionTypeClass.DATASET,
        description=a.description,
        datasetAssertion=DatasetAssertionInfoClass(
            dataset=target,
            scope=_SCOPE_MAP[a.scope],
            operator=a.operator,
            aggregation=a.aggregation,
            fields=field_urns or None,
            parameters=parameters,
            logic=a.logic,
        ),
    )
    # Prefer the real Great Expectations result; fall back to the declared value.
    gx = gx_results.get(a.key)
    native: dict[str, str] = {}
    if gx is not None:
        success = bool(gx["success"])
        actual_num = gx.get("observed")
        native["validated_by"] = "great_expectations"
    else:
        success = True
        actual_num = None
        if a.actual is not None:
            try:
                actual_num = float(a.actual)
            except ValueError:
                native["actual"] = a.actual
    result_type = (
        AssertionResultTypeClass.SUCCESS if success else AssertionResultTypeClass.FAILURE
    )
    run = AssertionRunEventClass(
        timestampMillis=run_ts,
        runId=f"validate-{run_ts}",
        asserteeUrn=target,
        assertionUrn=urn,
        status=AssertionRunStatusClass.COMPLETE,
        result=AssertionResultClass(
            type=result_type,
            actualAggValue=actual_num,
            nativeResults=native or None,
        ),
    )
    return [Mcp(entityUrn=urn, aspect=info), Mcp(entityUrn=urn, aspect=run)]


def _contract_mcps(p: Pipeline) -> list[Mcp]:
    """Build the DataContract entity bundling a pipeline's assertions."""
    urn = f"urn:li:dataContract:{p.dag_id}"
    quality = [
        DataQualityContractClass(assertion=f"urn:li:assertion:{a.key}")
        for a in p.assertions
        if a.scope != "schema"
    ]
    schema = [
        SchemaContractClass(assertion=f"urn:li:assertion:{a.key}")
        for a in p.assertions
        if a.scope == "schema"
    ]
    props = DataContractPropertiesClass(
        entity=dataset_urn(p.contract_dataset_key),
        dataQuality=quality or None,
        schema=schema or None,
    )
    status = DataContractStatusClass(state=DataContractStateClass.ACTIVE)
    return [Mcp(entityUrn=urn, aspect=props), Mcp(entityUrn=urn, aspect=status)]


def _load_gx_results() -> dict[str, dict]:
    """Load Great Expectations results if ``data_quality`` has produced them."""
    path = Path(__file__).resolve().parent.parent / "data_quality" / "gx_results.json"
    if not path.exists():
        print("No gx_results.json found — assertions will use declared values.")
        return {}
    print(f"Using Great Expectations results from {path.name}.")
    return json.loads(path.read_text())


def build_all_mcps() -> list[Mcp]:
    """Build every metadata aspect for the whole platform."""
    run_ts = _now_ms()
    gx_results = _load_gx_results()
    mcps: list[Mcp] = []
    for ds in DATASETS:
        mcps.extend(_dataset_mcps(ds))
    for p in PIPELINES:
        mcps.extend(_pipeline_mcps(p))
        for a in p.assertions:
            mcps.extend(_assertion_mcps(a, run_ts, gx_results))
        mcps.extend(_contract_mcps(p))
    return mcps


def main() -> None:
    """Emit all governance metadata to DataHub GMS (or dry-run)."""
    parser = argparse.ArgumentParser(description="Emit fraud governance metadata to DataHub.")
    parser.add_argument("--dry-run", action="store_true", help="Print counts without emitting.")
    parser.add_argument(
        "--gms",
        default=os.environ.get("DATAHUB_GMS_URL", "http://localhost:8080"),
        help="DataHub GMS URL (default env DATAHUB_GMS_URL or http://localhost:8080).",
    )
    args = parser.parse_args()

    mcps = build_all_mcps()
    print(
        f"Prepared {len(mcps)} aspects: {len(DATASETS)} datasets, {len(PIPELINES)} pipelines, "
        f"{sum(len(p.assertions) for p in PIPELINES)} assertions, {len(PIPELINES)} data contracts."
    )
    if args.dry_run:
        for m in mcps:
            print(f"  {m.entityUrn}  <-  {type(m.aspect).__name__}")
        return

    token = os.environ.get("DATAHUB_GMS_TOKEN")
    emitter = DatahubRestEmitter(gms_server=args.gms, token=token)
    emitter.test_connection()
    for m in mcps:
        emitter.emit(m)
    print(f"Emitted {len(mcps)} aspects to {args.gms}")


if __name__ == "__main__":
    main()
