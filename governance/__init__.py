"""DataHub governance package.

Declarative metadata for the fraud-detection lakehouse — datasets, the
DP1/DP2/DP3 pipelines, their lineage, and per-pipeline data-quality assertions /
data contracts — plus the emitter that pushes it all to DataHub GMS via the
``acryl-datahub`` REST SDK.

Modules:
    * :mod:`governance.platform_model` — the declarative model (single source of
      truth: datasets, pipelines, assertions).
    * :mod:`governance.datahub_ingest` — turns the model into DataHub aspects and
      emits them to GMS (``python -m governance.datahub_ingest``).
"""
