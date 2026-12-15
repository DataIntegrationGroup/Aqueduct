"""
Dagster asset: pvacd_manual_readings — runs the PVACD Manual dlt pipeline, fetching from
the meter manager REST API service incrementally and writing raw parquet to GCS.

First asset in the pipeline. Downstream: canonical_bundles_pvacd_manual.
"""

import logging

from dagster import AssetExecutionContext, Failure, MaterializeResult, MetadataValue, asset

from aqueduct_dagster.defs.dagster_logging import forward_python_logs_to_dagster
from aqueduct_dagster.sources.pvacd_manual.dlt_pipeline import build_pipeline, pvacd_manual_source

logger = logging.getLogger(__name__)


@asset(
    name="raw_pvacd_manual_readings",
    group_name="pvacd_manual",
    description="Raw PVACD Manual readings landed in GCS via dlt.",
    compute_kind="dlt",
)
def raw_pvacd_manual_readings(context: AssetExecutionContext) -> MaterializeResult:
    """Incrementally fetches PVACD Manual readings into GCS — first run from
    initial_start_date, later runs from each station's own cursor."""
    pipeline = build_pipeline()
    stats: dict = {}
    with forward_python_logs_to_dagster(context, "aqueduct_dagster.sources.pvacd_manual", "dlt"):
        load_info = pipeline.run(pvacd_manual_source(_stats=stats), loader_file_format="parquet")
    context.log.info("PVACD Manual dlt load complete: %s", load_info)
    errored: int = stats.get("locations_errored", 0)
    fetched: int = stats.get("locations_fetched", 0)
    skipped: int = stats.get("locations_skipped", 0)
    failed_ids: list[int] = stats.get("failed_location_ids", [])
    if errored > 0:
        context.log.warning(
            "PVACD Manual ingest: %d location(s) errored and will retry next run: %s",
            errored,
            failed_ids,
        )
    if errored > 0 and fetched == 0:
        raise Failure(
            description=f"All active PVACD Manual locations failed ({errored} errored, 0 fetched)",
            metadata={
                "locations_errored": MetadataValue.int(errored),
                "locations_fetched": MetadataValue.int(fetched),
                "failed_location_ids": MetadataValue.json(failed_ids),
            },
        )
    return MaterializeResult(
        metadata={
            "rows_yielded": MetadataValue.text(stats.get("rows_yielded", 0)),
            "pipeline_name": MetadataValue.text(pipeline.pipeline_name),
            "dataset_name": MetadataValue.text(pipeline.dataset_name),
            "locations_fetched": MetadataValue.int(fetched),
            "locations_skipped": MetadataValue.int(skipped),
            "locations_no_data": MetadataValue.int(stats.get("locations_no_data", 0)),
            "locations_errored": MetadataValue.int(errored),
            "failed_location_ids": MetadataValue.text(str(failed_ids)),
            "load_info": MetadataValue.text(str(load_info)),
        }
    )
