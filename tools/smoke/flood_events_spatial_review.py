"""Run a bounded spatial probe on existing project services, never on main data."""

import hashlib
import os

from flood_events_project_review import (
    _BUCKET,
    _CATALOG,
    _REPORT,
    _ROOT,
    require_isolated,
    review_catalog,
    rows,
)

from flashflood_data.core.lakehouse import LakehouseSettings
from flashflood_data.shared.spark.models import PinnedSnapshot, SparkApplicationRequest
from flashflood_data.shared.spark.submit import SparkGatewaySubmitter
from flashflood_data.storage.object_store import PyArrowS3ObjectStore


def main():
    require_isolated()
    settings = LakehouseSettings(_env_file=None, project_root=_ROOT)
    catalog = review_catalog(settings)
    runs = [
        r for r in rows(catalog, "meta.pipeline_runs") if r["job_name"] == "silver_flood_events"
    ]
    event_run = max(runs, key=lambda r: str(r["started_at"]))["pipeline_run_id"]
    signature = hashlib.sha256((_CATALOG + event_run + "spatial").encode()).hexdigest()
    pin = catalog.load_table(("silver", "dim_basin")).current_snapshot().snapshot_id
    request = SparkApplicationRequest(
        "spatial-" + signature[:24],
        "spatial-" + signature,
        "flood_spatial_review",
        "flood_events_spatial_review",
        (PinnedSnapshot("silver.dim_basin", pin),),
        signature,
        f"s3://{_BUCKET}/spatial-probe/{signature}/result.json",
        ("catalog_name=" + _CATALOG, "staging_bucket=" + _BUCKET, "event_run_id=" + event_run),
    )
    result = SparkGatewaySubmitter(os.environ["FLASHFLOOD_SPARK_GATEWAY_URL"]).submit(request)
    if result.status != "succeeded":
        raise RuntimeError(result.error_code)
    payload = PyArrowS3ObjectStore.from_settings(settings).read(
        request.output_manifest_uri.removeprefix("s3://")
    )
    (_REPORT.parent / "spatial-probe.json").write_bytes(payload)
    print(payload.decode(), flush=True)


if __name__ == "__main__":
    main()
