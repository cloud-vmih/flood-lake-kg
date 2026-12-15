"""Isolated Spark/Iceberg cold and replay test; uses only a temporary local warehouse."""

from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory


def _run(root, *, check_coverage=False, check_pdir=False):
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
        .config("spark.ui.showConsoleProgress", "false")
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
        if check_pdir:
            _check_pdir_revision(spark, root, config, weather, sources, basins, grid, data[0])
            return
        weights = _verify_weight_bootstrap(spark, grid, basins, config)
        if check_coverage:
            _check_gsmap_coverage(spark, root, config, weather, sources, basins, weights, data[0])
            return
        scope = plan_delta_scopes([group])["2026-01"]
        _check_ifs_cycles_and_era5_dependencies(spark, weather.schema, data[-1])
        matching = filter_delta_slices(spark, weather, scope)
        assert {r.slice_id for r in matching.collect()} == {"old", "new"}
        values, slices, _, gaps = _build_weather_values(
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
        assert gaps is None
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


def _check_pdir_revision(spark, root, config, weather, sources, basins, grid, template):
    from flashflood_data.pipelines.silver_weather import spark_job
    from flashflood_data.pipelines.silver_weather.incremental import (
        filter_delta_slices,
        plan_delta_scopes,
    )

    end = template["valid_time"].replace(minute=0)
    grid = grid.unionByName(spark.createDataFrame([
        ("pdir_now", "pdir-v1", "pdir-cell", 21),
        ("ifs_openmeteo", "ifs-v1", "ifs-cell", 24),
    ], grid.schema))
    weights = _verify_weight_bootstrap(spark, grid, basins, config)

    now = {
        **template, "slice_id": "now", "object_id": "now", "values": [10.0],
        "source_product": "gauge_now_v8",
        "valid_time": end, "window_start": end - timedelta(hours=1), "window_end": end,
    }
    pdir = {
        **now, "slice_id": "pdir-v1", "object_id": "pdir-v1", "source_id": "pdir_now",
        "source_product": "pdir_now_hourly", "source_grid_version": "pdir-v1",
        "unit": "mm", "value_kind": "interval_sum", "values": [12.34], "cell_indices": [21],
    }
    previous = {
        **pdir, "slice_id": "pdir-prior", "object_id": "pdir-prior", "values": [None],
        "valid_time": end - timedelta(hours=1), "window_start": end - timedelta(hours=2),
        "window_end": end - timedelta(hours=1),
    }
    runoff = {
        **now, "slice_id": "runoff", "object_id": "runoff", "source_id": "ifs_openmeteo",
        "source_product": "ecmwf_ifs", "source_grid_version": "ifs-v1", "variable": "runoff",
        "model_run_time": end - timedelta(hours=6), "unit": "mm",
        "value_kind": "preceding_hour_sum", "cell_indices": [24], "values": [1.0],
    }
    revised = {
        **pdir, "slice_id": "pdir-v2", "object_id": "pdir-v2", "source_revision": 2,
        "values": [0.0], "available_at": end + timedelta(hours=2),
    }
    initial = [now, pdir, previous, runoff]
    table = "fixture.silver.pdir_weather"

    def build(rows, changes):
        authority = spark.createDataFrame([
            (row["object_id"], "available", "{}", end, row["available_at"]) for row in rows
        ], sources.schema)
        scope = plan_delta_scopes(changes)["2026-01"]
        bronze = spark.createDataFrame(rows, weather.schema)
        matching = filter_delta_slices(spark, bronze, scope)
        values, selected, _, gaps = spark_job._build_weather_values(
            spark, matching, grid, weights, config, root + "/checkpoints", "2026-01",
            source_objects=authority, basins=basins, incremental=True,
        )
        assert gaps is None
        return values.checkpoint(eager=True), selected, scope

    def publish(values, selected, scope):
        return spark_job._publish_weather_values(
            spark, table, values, config, "2026-01", selected_slices=selected, delta_scope=scope,
        )

    values, selected, scope = build(initial, initial)
    spark.catalog.createTable(table, source="iceberg", schema=values.schema)
    publish(values, selected, scope)
    first = {row.source_slice_id: row for row in spark.table(table).collect()}
    assert {
        key: (row.source_id, row.source_product, row.source_grid_version, row.value,
              row.valid_coverage_fraction)
        for key, row in first.items()
    } == {
        "now": ("gsmap", "gauge_now_v8", "grid-v1", 10.0, 1.0),
        "pdir-v1": ("pdir_now", "pdir_now_hourly", "pdir-v1", 12.34, 1.0),
        "pdir-prior": ("pdir_now", "pdir_now_hourly", "pdir-v1", None, 0.0),
        "runoff": ("ifs_openmeteo", "ecmwf_ifs", "ifs-v1", 1.0, 1.0),
    }
    assert first["pdir-v1"].window_start == first["now"].window_start
    assert first["pdir-v1"].window_end == first["now"].window_end
    assert (first["pdir-v1"].unit, first["pdir-v1"].value_kind) == ("mm", "interval_sum")

    values, selected, scope = build([*initial, revised], [revised])
    assert [(row.source_slice_id, row.value) for row in values.collect()] == [("pdir-v2", 0.0)]
    snapshot = publish(values, selected, scope)
    assert snapshot.snapshot_id == publish(values, selected, scope).snapshot_id
    latest = spark.table(table).collect()
    assert len(latest) == len(first) + 1
    assert {row.source_slice_id: row for row in latest if row.source_slice_id != "pdir-v2"} == first


def _check_gsmap_coverage(spark, root, config, weather, sources, basins, weights, template):
    import json
    from unittest import TestCase
    from unittest.mock import patch

    from pyspark.sql import functions as f

    from flashflood_data.pipelines.silver_weather import spark_job

    end = template["valid_time"].replace(hour=1, minute=0)
    gsmap = {
        **template, "slice_id": "gsmap-incomplete", "object_id": "gsmap-object",
        "valid_time": end, "window_start": end - timedelta(hours=1), "window_end": end,
        "cell_indices": [13], "values": [3.0],
    }
    era5 = {
        **gsmap, "slice_id": "era5-complete", "object_id": "era5-object",
        "source_id": "era5_land", "source_product": "era5_land",
        "variable": "total_precipitation", "unit": "m",
        "value_kind": "accumulation_since_00_utc", "cell_indices": [12], "values": [0.002],
    }
    authority = spark.createDataFrame(
        [(row["object_id"], "available", "{}", end, end) for row in (gsmap, era5)],
        sources.schema,
    )
    grid = spark.createDataFrame(
        [(row["source_id"], "grid-v1", "cell", 12) for row in (gsmap, era5)],
        "source_id string, source_grid_version string, source_grid_id string, cell_index long",
    )
    weights = weights.unionByName(weights.withColumn("source_id", f.lit("era5_land")))
    input_slices = spark.createDataFrame([gsmap, era5], weather.schema)

    def build(slices, *, incremental=False, coverage_repair=False):
        return spark_job._build_weather_values(
            spark, slices.withColumn("is_output", f.lit(True)), grid, weights, config,
            root + "/coverage-checkpoints", "2026-01", source_objects=authority, basins=basins,
            incremental=incremental, coverage_repair=coverage_repair,
        )

    with patch("flashflood_data.pipelines.silver_weather.weights.build_grid_basin_weights",
               return_value=weights):
        for incremental in (True, False):
            fallback, fallback_slices, _, gaps = build(input_slices, incremental=incremental)
            assert [(r.source_slice_id, r.value) for r in fallback.collect()] == [
                ("era5-complete", 2.0),
            ]
            assert [(r.slice_id, r.object_id, r.missing_cell_indices) for r in gaps.collect()] == [
                ("gsmap-incomplete", "gsmap-object", [12]),
            ]
            rejected = spark_job._coverage_gap_quarantine(
                gaps, target_dataset_id=config.output_table, pipeline_run_id="fixture-run",
                quality_policy_id=config.quality_policy_id, input_table=config.weather_table,
                input_snapshot_id=100, parser_version=config.contract_version, rejected_at=end,
            ).first()
            assert rejected.input_snapshot_id == 100
            assert rejected.rule_ids == ["weather_missing_required_cells"]
            record = json.loads(rejected.record_json)
            assert (record["slice_id"], record["object_id"], record["missing_cell_indices"]) == (
                "gsmap-incomplete", "gsmap-object", [12],
            )

        values, _, _, gaps = build(input_slices.filter("source_id = 'gsmap'"), incremental=True)
        assert not values.collect()
        assert gaps.count() == 1
        table = "fixture.silver.cold_weather"
        spark.catalog.createTable(table, source="iceberg", schema=values.schema)
        assert spark.table(f"{table}.snapshots").count() == 0
        snapshot = spark_job._publish_or_reuse(
            spark, table, values, ("business_key_hash",), allow_empty_snapshot=True,
        )
        assert snapshot.row_count == 0
        assert snapshot.snapshot_id == spark_job._publish_or_reuse(
            spark, table, values, ("business_key_hash",), allow_empty_snapshot=True,
        ).snapshot_id
        spark_job._publish_weather_values(
            spark, table, fallback, config, "2026-01", selected_slices=fallback_slices,
        )
        assert [(r.source_slice_id, r.value) for r in spark.table(table).collect()] == [
            ("era5-complete", 2.0),
        ]

        corrected = {
            **gsmap, "slice_id": "gsmap-corrected", "cell_indices": [12],
            "source_revision": 2,
        }
        values, selected_slices, _, gaps = build(
            input_slices.unionByName(spark.createDataFrame([corrected], weather.schema)),
            incremental=True,
        )
        assert gaps is None
        assert {r.source_slice_id for r in values.collect()} == {"era5-complete", "gsmap-corrected"}
        spark_job._publish_weather_values(
            spark, table, values, config, "2026-01", selected_slices=selected_slices,
        )
        assert {(r.source_slice_id, r.value) for r in spark.table(table).collect()} == {
            ("era5-complete", 2.0), ("gsmap-corrected", 3.0),
        }

        with TestCase().assertRaisesRegex(ValueError, "lacks an eligible logical source slice"):
            build(input_slices, coverage_repair=True)
        orphan = {**gsmap, "slice_id": "orphan", "object_id": "missing-meta"}
        with TestCase().assertRaisesRegex(ValueError, "missing pinned source object metadata"):
            build(
                input_slices.unionByName(spark.createDataFrame([orphan], weather.schema)),
                incremental=True,
            )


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
    pairs = sorted((row.source_id, row.source_grid_version) for row in grid.collect())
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
        pairs,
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
        assert sorted((row.source_id, row.source_grid_version) for row in rows) == pairs
        # Independent pyproj EPSG:4326 → EPSG:6933 reference area for the fixture.
        assert all(isclose(row.intersection_area_m2, 11548376596.239113, rel_tol=1e-7)
                   for row in rows)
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


def test_gsmap_coverage_gap_allows_era5_fallback_but_blocks_repair(tmp_path):
    import pytest

    pytest.importorskip("pyspark")
    _run(str(tmp_path), check_coverage=True)


def test_pdir_and_gsmap_coexist_and_only_changed_pdir_hour_is_revised(tmp_path):
    import pytest

    pytest.importorskip("pyspark")
    _run(str(tmp_path), check_pdir=True)


def _check_gfs_month_boundary():
    from pyspark.sql import SparkSession

    from flashflood_data.pipelines.silver_weather.incremental import (
        filter_delta_slices,
        plan_delta_scopes,
    )

    spark = (
        SparkSession.builder.master("local[1]")
        .appName("gfs-month-boundary")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    try:
        cycle = datetime(2022, 5, 31, 18, tzinfo=timezone.utc)  # noqa: UP017
        predecessor_end = cycle + timedelta(hours=5)
        anchor_end = cycle + timedelta(hours=6)
        group = {
            "source_id": "gfs_surface",
            "source_product": "noaa_gfs_surface_flux",
            "source_grid_version": "gfs-grid",
            "spatial_scope_id": "sonla",
            "source_cycle_id": "2022053118",
            "variable": "surface_runoff",
            "vertical_level": "surface",
            "model_run_time": cycle,
            "window_start": cycle,
        }
        predecessor = {
            **group, "slice_id": "predecessor", "valid_time": predecessor_end,
            "window_end": predecessor_end,
        }
        anchor = {
            **group, "slice_id": "anchor", "valid_time": anchor_end, "window_end": anchor_end,
        }
        bronze = spark.createDataFrame([predecessor, anchor])
        scope = plan_delta_scopes([predecessor, anchor])["2022-06"]
        selected = {r.slice_id: r for r in filter_delta_slices(spark, bronze, scope).collect()}
        assert set(selected) == {"anchor", "predecessor"}
        assert selected["anchor"].is_output and selected["anchor"].anchor_key
        assert not selected["predecessor"].is_output
        assert selected["predecessor"].anchor_key is None
    finally:
        spark.stop()


def test_gfs_previous_month_dependency_does_not_count_as_change():
    import pytest

    pytest.importorskip("pyspark")
    _check_gfs_month_boundary()


if __name__ == "__main__":
    with TemporaryDirectory(prefix="silver-weather-delta-") as scratch:
        _run(scratch)
    print("PASS local Iceberg incremental scope, revision, MERGE, and replay")
