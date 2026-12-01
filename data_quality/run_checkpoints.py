"""Run the Great Expectations suites and publish results.

For each data pipeline (DP1/DP2/DP3) this:

1. loads the real data (Bronze from MinIO, Gold/feature from PostgreSQL),
2. runs the pipeline's GX suites via checkpoints,
3. builds **Data Docs** (HTML report) into ``docs/data_quality/data_docs``, and
4. writes ``data_quality/gx_results.json`` — pass/fail + observed values keyed by
   governance assertion key, consumed by :mod:`governance.datahub_ingest`.

Usage:
    uv run python -m data_quality.run_checkpoints
    uv run python -m data_quality.run_checkpoints --pipeline dp2_bronze_to_gold
"""

from __future__ import annotations

import argparse
import json
import shutil

import great_expectations as gx
from great_expectations import checkpoint as gx_checkpoint

from data_quality import sources
from data_quality.suites import CheckGroup, dp1_groups, dp2_groups, dp3_groups

#: GX project directory (context config + generated Data Docs).
GX_PROJECT_DIR = sources.REPO_ROOT / "data_quality" / "gx"
#: Where the published Data Docs site is committed for proof screenshots.
DATA_DOCS_DEST = sources.REPO_ROOT / "docs" / "data_quality" / "data_docs"
#: Machine-readable results consumed by the DataHub emitter.
GX_RESULTS_PATH = sources.REPO_ROOT / "data_quality" / "gx_results.json"


def _build_pipeline_groups() -> dict[str, list[CheckGroup]]:
    """Load data and build the check groups for every pipeline."""
    print("Loading Bronze (MinIO/Delta) and Gold + feature tables (PostgreSQL)...")
    bronze = sources.load_bronze()
    fact = sources.load_gold_table("fact_transaction")
    dim_customer = sources.load_gold_table("dim_customer")
    dim_merchant = sources.load_gold_table("dim_merchant")
    feat = sources.load_gold_table("feat_customer_total_orders_90d")
    print(
        f"  bronze={len(bronze)} fact={len(fact)} dim_customer={len(dim_customer)} "
        f"dim_merchant={len(dim_merchant)} feat={len(feat)}"
    )
    return {
        "dp1_ingest_bronze": dp1_groups(bronze),
        "dp2_bronze_to_gold": dp2_groups(fact, dim_customer, dim_merchant),
        "dp3_offline_features": dp3_groups(feat),
    }


def _numeric(value: object) -> float | None:
    """Return ``value`` as a float if it is a finite number, else None."""
    if isinstance(value, bool) or value is None:
        return None
    try:
        return float(value)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return None


def _run_group(
    context: gx.data_context.AbstractDataContext, datasource, pipeline: str, group: CheckGroup
):
    """Register + run one check group's checkpoint, returning its run result."""
    asset = datasource.add_dataframe_asset(f"{pipeline}.{group.name}")
    batch_def = asset.add_batch_definition_whole_dataframe("whole")
    suite = context.suites.add(gx.ExpectationSuite(name=f"{pipeline}.{group.name}"))
    for expectation in group.expectations:
        suite.add_expectation(expectation)
    validation_def = context.validation_definitions.add(
        gx.ValidationDefinition(name=f"{pipeline}.{group.name}", data=batch_def, suite=suite)
    )
    checkpoint = context.checkpoints.add(
        gx.Checkpoint(
            name=f"{pipeline}.{group.name}",
            validation_definitions=[validation_def],
            actions=[gx_checkpoint.UpdateDataDocsAction(name="update_data_docs")],
        )
    )
    return checkpoint.run(batch_parameters={"dataframe": group.frame})


def _collect(results: dict[str, dict], suite_result) -> None:
    """Fold one suite's expectation results into ``results`` keyed by assertion."""
    for record in suite_result.results:
        meta = record.expectation_config.meta or {}
        key = meta.get("assertion_key")
        if not key:
            continue
        observed = _numeric(record.result.get("observed_value"))
        entry = results.setdefault(
            key, {"success": True, "observed": None, "statement": meta.get("statement", "")}
        )
        entry["success"] = entry["success"] and bool(record.success)
        if entry["observed"] is None and observed is not None:
            entry["observed"] = observed


def _publish_data_docs(context: gx.data_context.AbstractDataContext) -> None:
    """Build Data Docs and copy the site into ``docs/data_quality``."""
    context.build_data_docs()
    site = GX_PROJECT_DIR / "gx" / "uncommitted" / "data_docs" / "local_site"
    if not site.exists():  # older/newer layout without the extra ``gx`` segment
        site = GX_PROJECT_DIR / "uncommitted" / "data_docs" / "local_site"
    DATA_DOCS_DEST.parent.mkdir(parents=True, exist_ok=True)
    if DATA_DOCS_DEST.exists():
        shutil.rmtree(DATA_DOCS_DEST)
    shutil.copytree(site, DATA_DOCS_DEST)
    print(f"Data Docs published to {DATA_DOCS_DEST.relative_to(sources.REPO_ROOT)}/index.html")


def main() -> None:
    """Run the GX suites, publish Data Docs, and write the results JSON."""
    parser = argparse.ArgumentParser(description="Run Great Expectations for the data pipelines.")
    parser.add_argument("--pipeline", help="Run only this pipeline (dp1_/dp2_/dp3_...).")
    args = parser.parse_args()

    sources.load_dotenv()
    pipeline_groups = _build_pipeline_groups()
    if args.pipeline:
        pipeline_groups = {args.pipeline: pipeline_groups[args.pipeline]}

    # Clean project dir for a deterministic, idempotent run.
    if GX_PROJECT_DIR.exists():
        shutil.rmtree(GX_PROJECT_DIR)
    GX_PROJECT_DIR.mkdir(parents=True)
    context = gx.get_context(mode="file", project_root_dir=str(GX_PROJECT_DIR))
    datasource = context.data_sources.add_pandas("lakehouse")

    results: dict[str, dict] = {}
    all_ok = True
    for pipeline, groups in pipeline_groups.items():
        print(f"\n== {pipeline} ==")
        for group in groups:
            run_result = _run_group(context, datasource, pipeline, group)
            for suite_result in run_result.run_results.values():
                _collect(results, suite_result)
            status = "PASS" if run_result.success else "FAIL"
            all_ok = all_ok and run_result.success
            print(f"  {group.name}: {status}")

    _publish_data_docs(context)
    GX_RESULTS_PATH.write_text(json.dumps(results, indent=2, sort_keys=True))
    print(f"\nWrote {len(results)} assertion results to {GX_RESULTS_PATH.name}")
    passed = sum(1 for r in results.values() if r["success"])
    print(f"Assertions passing: {passed}/{len(results)}  (overall: {'PASS' if all_ok else 'FAIL'})")


if __name__ == "__main__":
    main()
