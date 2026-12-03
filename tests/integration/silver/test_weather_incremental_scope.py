"""Isolated Spark/Iceberg cold and replay test; uses only a temporary local warehouse."""

from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory


def _run(root):
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as f

    from flashflood_data.pipelines.silver_weather.config import load_weather_aggregation_config
    from flashflood_data.pipelines.silver_weather.incremental import (
        filter_delta_slices,
        plan_delta_scopes,
    )
    from flashflood_data.pipelines.silver_weather.spark_job import (
        _build_weather_values,
        _publish_weather_values,
    )

    config = load_weather_aggregation_config(
        Path(__file__).resolve().parents[3] / "config/pipelines/silver/weather_aggregation.yaml"
    )
    spark = (
        SparkSession.builder.master("local[1]")
        .appName("weather-delta-test")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.catalog.fixture", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.fixture.type", "hadoop")
        .config("spark.sql.catalog.fixture.warehouse", root + "/iceberg")
        .config(
            "spark.sql.extensions",
            (
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,"
                "org.apache.sedona.sql.SedonaSqlExtensions"
            ),
        )
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        end = datetime(2026, 1, 31, 12, 30, tzinfo=timezone.utc)  # noqa: UP017
        group = {
            "source_id": "gsmap",
            "source_product": "now",
            "source_grid_version": "grid-v1",
            "spatial_scope_id": "sonla",
            "source_cycle_id": "cycle",
            "model_run_time": None,
            "window_start": end - timedelta(hours=1),
            "window_end": end,
            "valid_time": end,
            "vertical_level": "surface",
            "variable": "precipitation",
        }
        data = []
        for sid, month, amount, revision in [
            ("old", 1, 1.0, 1),
            ("new", 1, 3.0, 2),
            ("outside", 2, 4.0, 1),
        ]:
            time = end.replace(month=month, day=1 if month == 2 else 31)
            data.append(
                {
                    **group,
                    "slice_id": sid,
                    "object_id": sid,
                    "valid_time": time,
                    "window_start": time - timedelta(hours=1),
                    "window_end": time,
                    "source_revision": revision,
                    "cell_indices": [12],
                    "values": [amount],
                    "unit": "mm/h",
                    "value_kind": "rate",
                    "available_at": time,
                    "ingest_run_id": "run",
                    "parser_version": "v1",
                    "quality_status": "passed",
                }
            )
        weather = spark.createDataFrame(
            data,
            """
            slice_id string, object_id string, source_id string, source_product string,
            source_grid_version string, spatial_scope_id string, source_cycle_id string,
            model_run_time timestamp, valid_time timestamp, window_start timestamp, window_end timestamp,
            variable string, vertical_level string, source_revision int, cell_indices array<long>,
            values array<double>, unit string, value_kind string, available_at timestamp,
            ingest_run_id string, parser_version string, quality_status string
        """,
        )
        sources = spark.createDataFrame(
            [
                (
                    row["object_id"],
                    "available",
                    "{}",
                    end,
                    end + timedelta(hours=row["source_revision"]),
                )
                for row in data
            ],
            "object_id string,status string,provider_metadata_json string,provider_issued_at timestamp,retrieved_at timestamp",
        )
        basins = spark.createDataFrame([("basin", "v1")], "basin_id string, basin_version string")
        grid = spark.createDataFrame(
            [("gsmap", "grid-v1", "cell", 12)],
            "source_id string, source_grid_version string, source_grid_id string, cell_index long",
        )
        spark.sql("CREATE NAMESPACE fixture.silver")
        weights = _verify_weight_bootstrap(spark, grid, basins, config)
        scope = plan_delta_scopes([group])["2026-01"]
        _check_ifs_cycles_and_era5_dependencies(spark, weather.schema, data[-1])
        matching = filter_delta_slices(spark, weather, scope)
        assert {r.slice_id for r in matching.collect()} == {"old", "new"}
        values, slices, _ = _build_weather_values(
            spark,
            matching,
            grid,
            weights,
            config,
            root + "/checkpoints",
            "2026-01",
            source_objects=sources,
            basins=basins,
            incremental=True,
        )
        values = values.checkpoint(eager=True)
        assert [(r.source_slice_id, r.value) for r in values.collect()] == [("new", 3.0)]
        table = "fixture.silver.basin_weather_value"
        (
            values.withColumn("business_key_hash", f.lit("unrelated-key"))
            .withColumn("valid_time", f.lit(end.replace(month=2, day=1)))
            .withColumn("value", f.lit(99.0))
            .writeTo(table)
            .using("iceberg")
            .create()
        )

        def publish():
            return _publish_weather_values(
                spark,
                table,
                values,
                config,
                "2026-01",
                selected_slices=slices,
                delta_scope=scope,
            )

        first = publish()
        assert first.snapshot_id == publish().snapshot_id
        assert sorted((r.source_slice_id, r.value) for r in spark.table(table).collect()) == [
            ("new", 3.0),
            ("new", 99.0),
        ]
    finally:
        spark.stop()


def _check_ifs_cycles_and_era5_dependencies(spark, schema, template):
    from flashflood_data.pipelines.silver_weather.incremental import (
        filter_delta_slices,
        plan_delta_scopes,
    )

    end = datetime(2026, 1, 31, 23, tzinfo=timezone.utc)  # noqa: UP017
    rows = []
    for cycle in ("00", "06"):
        rows.append(
            {
                **template,
                "slice_id": f"ifs-{cycle}",
                "source_id": "ifs_openmeteo",
                "source_product": "single_run",
                "source_cycle_id": cycle,
                "model_run_time": end.replace(hour=int(cycle)),
                "valid_time": end,
                "window_start": end - timedelta(hours=1),
                "window_end": end,
            }
        )
    for offset in (-1, 0, 1):
        valid = end + timedelta(hours=offset)
        rows.append(
            {
                **template,
                "slice_id": f"era-{offset}",
                "source_id": "era5_land",
                "source_product": "reanalysis",
                "variable": "surface_runoff",
                "source_cycle_id": valid.strftime("%Y-%m"),
                "valid_time": valid,
                "window_start": end.replace(hour=0),
                "window_end": valid,
            }
        )
    bronze = spark.createDataFrame(rows, schema)

    def selected(change, month):
        scope = plan_delta_scopes([change])[month]
        return {
            (r.slice_id, r.is_output) for r in filter_delta_slices(spark, bronze, scope).collect()
        }

    assert selected(rows[0], "2026-01") == {("ifs-00", True)}
    assert selected(rows[3], "2026-01") == {("era--1", False), ("era-0", True)}
    assert selected(rows[3], "2026-02") == {("era-0", False), ("era-1", True)}


def _verify_weight_bootstrap(spark, grid, basins, config):
    from math import isclose
    from types import SimpleNamespace
    from unittest.mock import patch

    from pyspark.sql import functions as f

    from flashflood_data.pipelines.silver_weather import evidence, spark_job
    from flashflood_data.shared.spark.models import PinnedSnapshot
    from flashflood_data.shared.spark.snapshots import SparkSnapshotManager

    manager = SparkSnapshotManager("fixture")
    table = manager.qualify(config.weight_table)
    spark.sql(f"""CREATE TABLE {table} (
        source_id STRING, source_grid_version STRING, source_grid_id STRING, basin_id STRING,
        basin_version STRING, geometry_processing_version STRING, intersection_area_m2 DOUBLE,
        weight_by_basin DOUBLE, weight_by_grid DOUBLE, quality_status STRING
    ) USING iceberg""")
    geometry = f.expr(
        "ST_AsBinary(ST_GeomFromText('POLYGON((103 20,104 20,104 21,103 21,103 20))'))"
    )
    inputs = [
        spark,
        manager,
        table,
        grid.withColumn("geometry_wkb", geometry).withColumn("crs", f.lit("EPSG:4326")),
        basins.withColumn("geometry_wkb", geometry).withColumn("crs", f.lit("EPSG:4326")),
        config,
        SimpleNamespace(pipeline_run_id="fixture"),
        {
            config.grid_table: PinnedSnapshot(config.grid_table, 1),
            config.basin_table: PinnedSnapshot(config.basin_table, 2),
        },
        [("gsmap", "grid-v1")],
    ]
    receipts = {}
    with (
        patch.object(evidence, "evidence_connection", return_value={}),
        patch.object(
            evidence, "has_verified_weights", side_effect=lambda part, _: part["uri"] in receipts
        ),
        patch.object(
            spark_job,
            "put_json_manifest",
            side_effect=lambda uri, payload, **kw: receipts.update({uri: payload}),
        ),
    ):
        weights, first, _ = spark_job._delta_weights(*inputs)
        rows = weights.collect()
        assert len(rows) == 1
        # Independent pyproj EPSG:4326 → EPSG:6933 reference area for the fixture.
        assert isclose(rows[0].intersection_area_m2, 11548376596.239113, rel_tol=1e-7)
        with patch.object(
            spark_job, "build_grid_basin_weights", side_effect=AssertionError("unexpected overlay")
        ):
            weights, replay, _ = spark_job._delta_weights(*inputs)
            assert replay.snapshot_id == first.snapshot_id
        return weights


def test_shifted_now_delta_keeps_unrelated_iceberg_rows_and_replays(tmp_path):
    import pytest

    pytest.importorskip("pyspark")
    _run(str(tmp_path))


if __name__ == "__main__":
    with TemporaryDirectory(prefix="silver-weather-delta-") as scratch:
        _run(scratch)
    print("PASS local Iceberg incremental scope, revision, MERGE, and replay")
