"""Roundtrip real signed MinIO evidence against disposable, local Iceberg data.

Run through the compose spark-submit service with --master local[1] and
--driver-memory 512m. Only s3://staging/smoke/weather-selection/<uuid>/ is written;
content-addressed smoke objects are retained. No production catalog is used.
"""

from copy import deepcopy
from dataclasses import asdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from pyspark.sql import SparkSession

from flashflood_data.pipelines.silver_weather.config import load_weather_aggregation_config
from flashflood_data.pipelines.silver_weather.evidence import (
    evidence_connection,
    fetch_evidence_part,
)
from flashflood_data.pipelines.silver_weather.pipeline import ALGORITHM_VERSION, JOB_NAME
from flashflood_data.pipelines.silver_weather.reader import read_active_weather_observations
from flashflood_data.pipelines.silver_weather.spark_job import write_selection_evidence
from flashflood_data.shared.spark.models import PinnedSnapshot, SparkApplicationRequest
from flashflood_data.shared.spark.snapshots import SparkSnapshotManager

UTC = timezone.utc  # noqa: UP017 - Spark image uses Python 3.10.
TABLE = "silver.basin_weather_value"
QUALIFIED = "weather_evidence_test." + TABLE
SCHEMA = (
    "business_key_hash string, source_slice_id string, basin_id string, basin_version string, "
    "source_id string, source_product string, valid_time timestamp, window_start timestamp, "
    "window_end timestamp, variable string, vertical_level string, value double, unit string, "
    "value_kind string, valid_coverage_fraction double"
)
SELECTED_SCHEMA = (
    "slice_id string, object_id string, source_id string, source_product string, "
    "source_cycle_id string, source_grid_version string, valid_time timestamp, "
    "source_revision int, cell_indices array<bigint>"
)
END = datetime(2020, 2, 1, 1, tzinfo=UTC)


def observation(key, slice_id, source, *, basin="nodata", value=2.0, time=END):
    return (key, slice_id, basin, "v1", source, source, time, time - timedelta(hours=1),
            time, "precipitation", "surface", value, "mm", "interval_sum", 1.0)


def main():
    config = load_weather_aggregation_config(
        Path("/opt/flashflood/config/pipelines/silver/weather_aggregation.yaml")
    )
    prefix = f"s3://staging/smoke/weather-selection/{uuid4().hex}"
    with TemporaryDirectory(prefix="weather-selection-evidence-smoke-") as workspace:
        spark = (
            SparkSession.builder.master("local[1]").appName("weather-selection-evidence-smoke")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "1")
            .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
            .config("spark.sql.catalog.weather_evidence_test", "org.apache.iceberg.spark.SparkCatalog")
            .config("spark.sql.catalog.weather_evidence_test.type", "hadoop")
            .config("spark.sql.catalog.weather_evidence_test.warehouse", f"{workspace}/warehouse")
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("ERROR")
        try:
            spark.sql("CREATE NAMESPACE weather_evidence_test.silver")
            spark.sql(f"CREATE TABLE {QUALIFIED} ({SCHEMA}) USING iceberg")
            rows = [
                observation("historical-valid", "old-gsmap", "gsmap", value=9.0),
                observation("active-nodata", "new-gsmap", "gsmap", value=None),
                observation("active-fallback", "era-nodata", "era5_land"),
                observation("active-zero", "zero-gsmap", "gsmap", basin="zero", value=0.0),
                observation("suppressed-fallback", "era-zero", "era5_land", basin="zero"),
                observation("dependency", "january-predecessor", "era5_land",
                            basin="dependency", time=END - timedelta(hours=2)),
            ]
            spark.createDataFrame(rows, SCHEMA).writeTo(QUALIFIED).append()
            manager = SparkSnapshotManager("weather_evidence_test")
            pinned, = manager.pin(spark, (TABLE,))
            selected_rows = [
                (slice_id, "object-" + slice_id, source, source, "cycle", "grid", time, 2, [1, 2])
                for slice_id, source, time in (
                    ("new-gsmap", "gsmap", END), ("era-nodata", "era5_land", END),
                    ("zero-gsmap", "gsmap", END), ("era-zero", "era5_land", END),
                    ("january-predecessor", "era5_land", END - timedelta(hours=2)),
                )
            ]
            request = SparkApplicationRequest(
                application_id="weather-selection-evidence-smoke", pipeline_run_id=uuid4().hex,
                pipeline=JOB_NAME, entrypoint="flashflood_data.pipelines.silver_weather.spark_job",
                snapshots=(pinned,), build_signature=uuid4().hex,
                output_manifest_uri=prefix + "/result.json",
                arguments=("outputs=silver.basin_weather_value", "batch_month=2020-02"),
            )
            evidence = write_selection_evidence(
                spark, request, spark.createDataFrame(selected_rows, SELECTED_SCHEMA),
                spark.createDataFrame([("era5_land", "grid", [1, 2])],
                    "source_id string, source_grid_version string, required_indices array<bigint>"),
            )
            manifest = {
                "algorithm_version": ALGORITHM_VERSION, "build_signature": request.build_signature,
                "outputs": [asdict(pinned)], "selection_evidence": evidence,
            }
            # Append after pinning; the selected slice ID would otherwise admit this row.
            spark.createDataFrame([
                observation("post-pin-sentinel", "new-gsmap", "gsmap", basin="later"),
            ], SCHEMA).writeTo(QUALIFIED).append()
            assert spark.table(QUALIFIED).count() == 7
            active = read_active_weather_observations(spark, manager, pinned, manifest, config)
            observed = {row.business_key_hash: row.value for row in active.collect()}
            assert observed == {
                "active-nodata": None, "active-fallback": 2.0, "active-zero": 0.0,
            }, observed
            # A mismatched manifest fails before any evidence or table read.
            try:
                read_active_weather_observations(
                    spark, manager, PinnedSnapshot(TABLE, pinned.snapshot_id + 1), manifest, config,
                )
            except ValueError as error:
                assert "snapshot differs" in str(error), str(error)
            else:
                raise AssertionError("snapshot mismatch was accepted")
            # Execute a genuine signed GET on a worker, then reject a mutated digest.
            bad_part = deepcopy(evidence["selected_slices_parts"][0])
            bad_part["sha256"] = "0" * 64
            connection = evidence_connection()

            def rejects_checksum(part):
                try:
                    fetch_evidence_part(part, connection)
                except ValueError as error:
                    return "checksum mismatch" in str(error)
                return False

            assert spark.sparkContext.parallelize([bad_part], 1).map(rejects_checksum).collect() == [True]
            print(f"WEATHER_SELECTION_EVIDENCE_SMOKE_OK prefix={prefix} snapshot={pinned.snapshot_id}", flush=True)
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
