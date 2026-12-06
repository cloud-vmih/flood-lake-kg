import json
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pytest
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.expressions import EqualTo

from flashflood_data.shared.spark.models import PinnedSnapshot
from flashflood_data.storage.iceberg_schemas import table_schema

ROOT = Path(__file__).parents[4]
NOW = datetime(2026, 11, 27, tzinfo=UTC)
ROAD = "silver.dim_road_edge"
RIVER = "silver.dim_river_reach"
BASIN = "silver.dim_basin"
OSM = "bronze.osm_feature_raw"
ROAD_OUTPUTS = ("silver.dim_road_node", ROAD, "silver.road_basin")
RIVER_OUTPUTS = (RIVER, "silver.river_reach_edge", "silver.river_basin")


def _row(schema, **values):
    defaults = {
        pa.string(): "fixture",
        pa.timestamp("us", tz="UTC"): NOW,
        pa.binary(): b"geometry",
        pa.list_(pa.float64()): [103.0, 21.0, 104.0, 22.0],
        pa.bool_(): False,
    }
    return {
        field.name: values.get(field.name, None if field.nullable else defaults.get(field.type, 1))
        for field in schema
    }


def _append(catalog, name, *, omit=(), **values):
    identifier = tuple(name.split("."))
    schema = pa.schema([f for f in table_schema(identifier) if f.name not in omit])
    table = (
        catalog.load_table(identifier)
        if catalog.table_exists(identifier)
        else catalog.create_table(identifier, schema)
    )
    table.append(pa.Table.from_pylist([_row(schema, **values)], schema=schema))
    return table.current_snapshot().snapshot_id


def _run(
    catalog,
    run_id,
    job_name,
    outputs,
    *,
    versions=None,
    basin=None,
    osm=None,
    hour=0,
    declared_outputs=None,
):
    metrics = {"build_metadata": versions} if versions is not None else {}
    if declared_outputs is not None:
        metrics["output_snapshots"] = declared_outputs
    _append(
        catalog,
        "meta.pipeline_runs",
        pipeline_run_id=run_id,
        job_name=job_name,
        status="succeeded_with_warning",
        metrics_json=json.dumps(metrics),
        published_at=NOW + timedelta(hours=hour),
    )
    refs = [("output", name, pin) for name, pin in outputs.items()]
    if basin is not None:
        refs.append(("input", BASIN, basin))
    if osm is not None:
        refs.append(("input", OSM, osm))
    schema = table_schema(("meta", "table_snapshot_ref"))
    identifier = ("meta", "table_snapshot_ref")
    table = (
        catalog.load_table(identifier)
        if catalog.table_exists(identifier)
        else catalog.create_table(identifier, schema)
    )
    table.append(
        pa.Table.from_pylist(
            [
                _row(
                    schema,
                    pipeline_run_id=run_id,
                    role=role,
                    table_name=name,
                    iceberg_snapshot_id=pin,
                    quality_status="warning",
                )
                for role, name, pin in refs
            ],
            schema=schema,
        )
    )


@pytest.fixture
def history(tmp_path):
    catalog = SqlCatalog(
        "crossing_fixture",
        uri="sqlite:///:memory:",
        warehouse=(tmp_path / "warehouse").as_uri(),
    )
    for namespace in ("meta", "silver", "bronze"):
        catalog.create_namespace(namespace)
    return catalog


def _road(
    catalog,
    *,
    run_id="road-audit",
    hour=0,
    omit=(),
    include_overlap=True,
    basin_valid_to=None,
    osm=None,
    routing_aoi_version=None,
):
    basin = _append(
        catalog,
        BASIN,
        basin_version="basin-current",
        crs="EPSG:4326",
        valid_to=basin_valid_to,
    )
    outputs = {
        name: _append(
            catalog,
            name,
            road_version="road-current",
            basin_version="basin-current",
            crs="EPSG:4326",
            omit=omit if name == ROAD else (),
        )
        for name in ROAD_OUTPUTS
        if include_overlap or name != "silver.road_basin"
    }
    _run(
        catalog,
        run_id,
        "silver_road_network",
        outputs,
        basin=basin,
        osm=osm,
        hour=hour,
        versions={
            "road_version": "road-current",
            "basin_version": "basin-current",
            **({"routing_aoi_version": routing_aoi_version} if routing_aoi_version else {}),
        },
    )
    return outputs[ROAD], basin


def _river(
    catalog,
    *,
    version="river-live",
    run_id="river-core",
    metadata=True,
    hour=0,
    job_name="silver_river_network",
):
    outputs = {
        name: _append(catalog, name, river_version=version, crs="EPSG:4326")
        for name in RIVER_OUTPUTS
    }
    _run(
        catalog,
        run_id,
        job_name,
        outputs,
        hour=hour,
        versions={"river_version": version} if metadata else None,
    )
    return outputs[RIVER]


def _discover(catalog, *, legacy=(), include_osm_waterways=None, **kwargs):
    from flashflood_data.pipelines.silver_crossings.config import CrossingsConfig
    from flashflood_data.pipelines.silver_crossings.discovery import discover_crossing_inputs

    config = {"legacy_river_versions": legacy, **kwargs}
    if include_osm_waterways is not None:
        config["include_osm_waterways"] = include_osm_waterways
    return discover_crossing_inputs(catalog, CrossingsConfig.model_validate(config))


def test_routing_crossings_reuses_exact_scope_from_audited_road(history):
    version = "routing-" + "1" * 64
    _road(history)
    _river(history)
    with pytest.raises(ValueError, match="routing AOI"):
        _discover(history, network_scope="routing")
    road_pin, _ = _road(history, run_id="routing-road-audit", hour=1, routing_aoi_version=version)
    bundle = _discover(history, network_scope="routing")
    assert bundle.routing_aoi_version == version
    assert bundle.road_run_id == "routing-road-audit"
    assert bundle.snapshots[0] == PinnedSnapshot(ROAD, road_pin)


def test_build_identity_binds_all_three_versions_pins_and_policy():
    from flashflood_data.pipelines.silver_crossings.config import CrossingsConfig
    from flashflood_data.pipelines.silver_crossings.models import CrossingInputBundle
    from flashflood_data.pipelines.silver_crossings.pipeline import (
        CrossingsBuildPlan,
        configuration_hash,
        plan_crossings_build,
    )

    config = CrossingsConfig()
    bundle = CrossingInputBundle(
        (PinnedSnapshot(BASIN, 303), PinnedSnapshot(RIVER, 202), PinnedSnapshot(ROAD, 101)),
        "road-1",
        "river-1",
        "basin-1",
        "road-audit",
        "river-audit",
    )
    config_hash = configuration_hash(config, b"policy v1")
    baseline = plan_crossings_build(bundle, config, "crossings-v1", config_hash)
    assert tuple(pin.table for pin in baseline.bundle.snapshots) == (ROAD, RIVER, BASIN)
    assert (
        CrossingsBuildPlan.from_document(json.loads(json.dumps(baseline.to_document()))) == baseline
    )
    assert baseline == plan_crossings_build(
        replace(bundle, snapshots=bundle.snapshots[::-1]), config, "crossings-v1", config_hash
    )
    alternatives = [
        replace(bundle, **{f"{name}_version": f"{name}-2"}) for name in ("road", "river", "basin")
    ] + [
        replace(
            bundle,
            snapshots=tuple(
                PinnedSnapshot(pin.table, pin.snapshot_id + 1) if pos == index else pin
                for pos, pin in enumerate(bundle.snapshots)
            ),
        )
        for index in range(3)
    ]
    for alternative in alternatives:
        assert plan_crossings_build(alternative, config, "crossings-v1", config_hash) != baseline
        assert (
            plan_crossings_build(alternative, config, "crossings-v1", config_hash).build_signature
            != baseline.build_signature
        )
    assert plan_crossings_build(bundle, config, "crossings-v2", config_hash).build_signature != (
        baseline.build_signature
    )
    updated_hash = configuration_hash(config, b"policy v2")
    assert plan_crossings_build(bundle, config, "crossings-v1", updated_hash).build_signature != (
        baseline.build_signature
    )
    tampered = baseline.to_document()
    tampered["bundle"]["basin_version"] = "basin-2"
    with pytest.raises(ValueError, match="signature"):
        CrossingsBuildPlan.from_document(tampered)


def test_load_checked_crossing_config():
    from flashflood_data.pipelines.silver_crossings.config import load_crossings_config

    config = load_crossings_config(ROOT / "config/pipelines/silver/river_crossings.yaml")
    assert (config.target_crs, config.measurement_crs) == ("EPSG:4326", "EPSG:32648")
    assert config.tolerance_m == 0.25
    assert config.include_osm_waterways is True
    assert config.osm_duplicate_tolerance_m == 15.0
    assert config.geometry_processing_version == "crossing-v3-routing"
    assert config.network_scope == "routing"
    assert config.contract_version == "v2"
    assert config.legacy_river_versions[0].pipeline_run_id == "river-39db9e82aab20a1851730a79"
    assert config.legacy_river_versions[0].river_version == "river-908118d2908038a2"


def test_discovery_keeps_core_pin_after_enrichment_and_uses_road_basin_input(history):
    road_pin, basin_pin = _road(history)
    river_pin = _river(history)
    _river(history, run_id="river-osm", hour=2, job_name="silver_river_network_osm")
    _append(history, BASIN, basin_version="basin-later", crs="EPSG:4326")

    bundle = _discover(history)
    assert (bundle.road_run_id, bundle.river_run_id) == ("road-audit", "river-core")
    assert (bundle.road_version, bundle.river_version, bundle.basin_version) == (
        "road-current",
        "river-live",
        "basin-current",
    )
    assert bundle.snapshots == (
        PinnedSnapshot(ROAD, road_pin),
        PinnedSnapshot(RIVER, river_pin),
        PinnedSnapshot(BASIN, basin_pin),
    )


def test_discovery_uses_osm_pin_from_the_selected_road_audit(history):
    from flashflood_data.pipelines.silver_crossings.models import CrossingInputBundle

    old_osm_pin = _append(history, OSM, object_id="older-road-data")
    _road(history, osm=old_osm_pin)
    selected_osm_pin = _append(history, OSM, object_id="selected-road-data")
    road_pin, basin_pin = _road(history, run_id="road-new", hour=1, osm=selected_osm_pin)
    river_pin = _river(history)
    _append(history, OSM, object_id="latest-bronze-data")

    bundle = _discover(history, include_osm_waterways=True)
    assert bundle.snapshots == (
        PinnedSnapshot(ROAD, road_pin),
        PinnedSnapshot(RIVER, river_pin),
        PinnedSnapshot(BASIN, basin_pin),
        PinnedSnapshot(OSM, selected_osm_pin),
    )
    assert _discover(history).snapshots == bundle.snapshots[:3]

    document = {
        "snapshots": [
            {"table": pin.table, "snapshot_id": pin.snapshot_id}
            for pin in reversed(bundle.snapshots)
        ],
        "road_version": bundle.road_version,
        "river_version": bundle.river_version,
        "basin_version": bundle.basin_version,
        "road_run_id": bundle.road_run_id,
        "river_run_id": bundle.river_run_id,
    }
    assert CrossingInputBundle.from_document(document) == bundle


def test_discovery_requires_audited_osm_input_when_enabled(history):
    _road(history)
    _river(history)
    _append(history, OSM)

    with pytest.raises(ValueError, match=r"road-audit.*input snapshot.*bronze\.osm_feature_raw"):
        _discover(history, include_osm_waterways=True)


def test_reader_selects_good_waterways_from_pinned_road_objects(monkeypatch, tmp_path):
    spark_sql = pytest.importorskip("pyspark.sql")

    from flashflood_data.pipelines.silver_crossings.config import CrossingsConfig
    from flashflood_data.pipelines.silver_crossings.models import CrossingInputBundle
    from flashflood_data.pipelines.silver_crossings.pipeline import (
        configuration_hash,
        plan_crossings_build,
    )
    from flashflood_data.pipelines.silver_crossings.reader import read_crossing_inputs
    from flashflood_data.shared.spark.snapshots import SparkSnapshotManager

    spark = (
        spark_sql.SparkSession.builder.master("local[2]")
        .appName("crossing-reader-test")
        .config("spark.sql.warehouse.dir", str(tmp_path / "warehouse"))
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    road_pin, river_pin, basin_pin, osm_pin = (
        PinnedSnapshot(ROAD, 11),
        PinnedSnapshot(RIVER, 22),
        PinnedSnapshot(BASIN, 33),
        PinnedSnapshot(OSM, 44),
    )
    try:
        frames = {
            road_pin: spark.createDataFrame(
                [
                    ("edge-1", "road-1", b"road", "EPSG:4326", True, False, False, "0", 1, "osm-1"),
                    ("edge-2", "road-1", b"road", "EPSG:4326", True, False, False, "0", 2, "osm-1"),
                    ("edge-3", "road-2", b"road", "EPSG:4326", True, False, False, "0", 3, "osm-2"),
                ],
                "road_edge_id string, road_version string, geometry_wkb binary, crs string, "
                "bridge boolean, tunnel boolean, ford boolean, osm_layer string, osm_way_id bigint, "
                "source_object_id string",
            ),
            river_pin: spark.createDataFrame(
                [("reach-1", "river-1", b"reach", "EPSG:4326")],
                "river_reach_id string, river_version string, geometry_wkb binary, crs string",
            ),
            basin_pin: spark.createDataFrame(
                [("basin-1", "basin-1", b"basin", "EPSG:4326", None)],
                "basin_id string, basin_version string, geometry_wkb binary, crs string, "
                "valid_to timestamp",
            ),
            osm_pin: spark.createDataFrame(
                [
                    ("way", "10", "osm-1", '{"waterway":"river"}', b"river", "EPSG:4326", "passed"),
                    (
                        "way",
                        "20",
                        "osm-1",
                        '{"waterway":"stream"}',
                        b"stream",
                        "EPSG:4326",
                        "warning",
                    ),
                    ("way", "30", "osm-1", '{"waterway":"ditch"}', b"ditch", "EPSG:4326", "passed"),
                    ("node", "40", "osm-1", '{"waterway":"river"}', b"node", "EPSG:4326", "passed"),
                    ("way", "50", "osm-1", '{"waterway":"river"}', b"river", "EPSG:4326", "failed"),
                    ("way", "60", "osm-2", '{"waterway":"river"}', b"river", "EPSG:4326", "passed"),
                ],
                "osm_type string, osm_id string, object_id string, tags_json string, "
                "geometry_wkb binary, crs string, quality_status string",
            ),
        }
        monkeypatch.setattr(SparkSnapshotManager, "read", lambda _, _spark, pin: frames[pin])
        bundle = CrossingInputBundle(
            (road_pin, river_pin, basin_pin, osm_pin),
            "road-1",
            "river-1",
            "basin-1",
            "road-audit",
            "river-audit",
        )
        config = CrossingsConfig(
            include_osm_waterways=True,
            geometry_processing_version="crossing-v2",
            contract_version="v2",
        )
        plan = plan_crossings_build(bundle, config, "policy", configuration_hash(config, b"policy"))

        _, _, _, waterways = read_crossing_inputs(spark, plan, "fixture")
        assert waterways.dtypes == [
            ("waterway_osm_id", "string"),
            ("waterway_object_id", "string"),
            ("geometry_wkb", "binary"),
            ("crs", "string"),
        ]
        assert [tuple(row) for row in waterways.orderBy("waterway_osm_id").collect()] == [
            ("10", "osm-1", b"river", "EPSG:4326"),
            ("20", "osm-1", b"stream", "EPSG:4326"),
        ]
    finally:
        spark.stop()


def test_discovery_does_not_fall_back_from_newer_partial_road_publish(history):
    _road(history)
    _road(history, run_id="road-new", hour=1, include_overlap=False)
    _river(history)
    with pytest.raises(ValueError, match=r"road-new.*silver\.road_basin"):
        _discover(history)


def test_discovery_selects_the_latest_successful_road_run(history):
    _road(history)
    road_pin, basin_pin = _road(history, run_id="road-new", hour=1)
    _river(history)

    bundle = _discover(history)
    assert bundle.road_run_id == "road-new"
    assert bundle.snapshots[0] == PinnedSnapshot(ROAD, road_pin)
    assert bundle.snapshots[2] == PinnedSnapshot(BASIN, basin_pin)


def test_discovery_uses_the_successful_repair_pin_and_keeps_untouched_core_outputs(history):
    _road(history)
    old_pin = _append(history, RIVER, river_version="river-live", crs="EPSG:4326")
    outputs = {
        name: _append(history, name, river_version="river-live", crs="EPSG:4326")
        for name in RIVER_OUTPUTS
    }
    _run(
        history,
        "river-core",
        "silver_river_network",
        outputs,
        versions={"river_version": "river-live"},
        declared_outputs={RIVER: outputs[RIVER]},
    )
    _append(
        history,
        "meta.table_snapshot_ref",
        pipeline_run_id="river-core",
        table_name=RIVER,
        role="output",
        quality_status="passed",
        iceberg_snapshot_id=old_pin,
    )

    assert _discover(history).snapshots[1] == PinnedSnapshot(RIVER, outputs[RIVER])


def test_discovery_fails_if_road_snapshot_lacks_crossing_tags(history):
    _road(history, omit=("ford", "osm_layer"))
    _river(history)
    with pytest.raises(ValueError, match=r"schema.*ford.*osm_layer"):
        _discover(history)


def test_discovery_fails_if_audited_road_snapshot_cannot_be_resolved(history):
    road_pin, basin_pin = _road(history)
    other = {
        name: history.load_table(tuple(name.split("."))).current_snapshot().snapshot_id
        for name in ROAD_OUTPUTS
    }
    _run(
        history,
        "road-expired",
        "silver_road_network",
        {**other, ROAD: road_pin + 1},
        basin=basin_pin,
        hour=1,
        versions={"road_version": "road-current", "basin_version": "basin-current"},
    )
    _river(history)
    with pytest.raises(ValueError, match=r"silver\.dim_road_edge.*expired"):
        _discover(history)


def test_discovery_does_not_replace_inactive_road_aoi_from_a_newer_snapshot(history):
    _road(history, basin_valid_to=NOW)
    _append(history, BASIN, basin_version="basin-current", crs="EPSG:4326")
    _river(history)

    with pytest.raises(ValueError, match=r"silver\.dim_basin.*basin-current.*pinned"):
        _discover(history)


def test_discovery_uses_approved_legacy_core_when_newer_version_was_retired(history):
    _road(history)
    river_pin = _river(history, metadata=False)
    _river(history, version="river-retired", run_id="river-later", hour=1)
    table = history.load_table(tuple(RIVER.split(".")))
    table.delete(EqualTo("river_version", "river-retired"))

    with pytest.raises(ValueError, match="River"):
        _discover(
            history, legacy=({"pipeline_run_id": "different-run", "river_version": "river-live"},)
        )
    overlaid = _discover(
        history,
        legacy=({"pipeline_run_id": "river-core", "river_version": "river-live"},),
    )
    assert overlaid.river_run_id == "river-core"
    assert overlaid.snapshots[1] == PinnedSnapshot(RIVER, river_pin)


def test_legacy_approval_requires_version_in_exact_pinned_snapshot(history):
    _road(history)
    _river(history, version="river-unrelated", metadata=False)
    _append(history, RIVER, river_version="river-live", crs="EPSG:4326")

    with pytest.raises(ValueError, match=r"river-live.*pinned"):
        _discover(
            history,
            legacy=({"pipeline_run_id": "river-core", "river_version": "river-live"},),
        )


def test_legacy_approval_does_not_override_a_declared_core_version(history):
    _road(history)
    _append(history, RIVER, river_version="river-active", crs="EPSG:4326")
    _river(history, version="river-retired")
    river = history.load_table(tuple(RIVER.split(".")))
    river.delete(EqualTo("river_version", "river-retired"))

    with pytest.raises(ValueError, match="no audited River core run has a live version"):
        _discover(
            history,
            legacy=({"pipeline_run_id": "river-core", "river_version": "river-active"},),
        )


def test_discovery_rejects_ambiguous_current_river_versions(history):
    _road(history)
    _river(history, version="river-first")
    _river(history, version="river-second", run_id="river-same-time")

    with pytest.raises(ValueError, match="ambiguous.*River"):
        _discover(history)
