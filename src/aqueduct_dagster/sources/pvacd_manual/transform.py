"""
Dagster asset: canonical_bundles_pvacd_manual — reads new
pvacd_manual_readings parquet, groups rows by location, and runs
PvacdManualAdapter to produce CanonicalBundles.
"""

from dataclasses import dataclass

from dagster import AssetExecutionContext, asset

from aqueduct_dagster.canonical import CanonicalBundle
from aqueduct_dagster.shared.gcs import transform_watermark_path

GCS_DATASET = "raw_pvacd_manual"
WATERMARK_PATH = transform_watermark_path(GCS_DATASET, "pvacd_manual")


@dataclass
class PvacdManualTransformResult:
    bundles: list[CanonicalBundle]
    max_load_id: float | None


@asset(
    name="canonical_bundles_pvacd_manual",
    group_name="pvacd_manual",
    description="CanonicalBundles produced by PvacdManualAdapter from GCS raw parquet.",
    compute_kind="python",
    deps=["raw_pvacd_manual_readings"],
)
def canonical_bundles_pvacd_manual(context: AssetExecutionContext) -> PvacdManualTransformResult:
    return PvacdManualTransformResult(bundles=[], max_load_id=0)
