"""Exercise crossing detection and quality with the Spark/Sedona runtime."""

from pathlib import Path
from types import SimpleNamespace

import pytest
from shapely import from_wkb, from_wkt
from shapely.geometry import box

from flashflood_data.pipelines.silver_crossings.quality import evaluate_crossings
from flashflood_data.pipelines.silver_crossings.transform import detect_crossings
from flashflood_data.shared.quality import load_quality_policy

ROOT = Path(__file__).resolve().parents[3]
WGS84 = "EPSG:4326"


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    spark_sql = pytest.importorskip("pyspark.sql")
    session = (
        spark_sql.SparkSession.builder.master("local[2]")
        .appName("river-crossing-test")
        .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("crossing-warehouse")))
        .config("spark.sql.extensions", "org.apache.sedona.sql.SedonaSqlExtensions")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.maxPlanStringLength", "8192")
        .getOrCreate()
    )
    try:
        if not session.catalog.functionExists("ST_Intersects"):
            pytest.skip("Spark does not have the Sedona SQL extensions installed")
        yield session
    finally:
        session.stop()


@pytest.fixture(autouse=True)
def clear_spark_cache(spark):
    yield
    spark.catalog.clearCache()


def _config(*, precision=7, osm=False):
    return SimpleNamespace(
        target_crs=WGS84,
        measurement_crs="EPSG:32648",
        coordinate_precision=precision,
        tolerance_m=0.25,
        geometry_processing_version="crossing-v2" if osm else "crossing-v1",
        include_osm_waterways=osm,
        osm_duplicate_tolerance_m=15.0,
    )


def _road(edge, wkt, *, bridge=None, tunnel=None, ford=None, crs=WGS84, source=None):
    wkb = from_wkt(wkt).wkb if isinstance(wkt, str) else wkt
    return edge, "road-v1", wkb, crs, bridge, tunnel, ford, "1", 1, source or f"source-{edge}"


def _inputs(spark, *roads, second_reach=False):
    reaches = [("reach", "LINESTRING (105 20.95, 105 21.15)")]
    if second_reach:
        reaches.extend(
            [
                ("shared-reach", "LINESTRING (105 21, 105.0001 21.007)"),
                ("remote-reach", "LINESTRING (105.3 20, 105.3 22)"),
            ]
        )
    return (
        spark.createDataFrame(
            roads,
            "road_edge_id string, road_version string, geometry_wkb binary, crs string, "
            "bridge boolean, tunnel boolean, ford boolean, osm_layer string, osm_way_id bigint, "
            "source_object_id string",
        ),
        spark.createDataFrame(
            [(key, "river-v1", from_wkt(wkt).wkb, WGS84) for key, wkt in reaches],
            "river_reach_id string, river_version string, geometry_wkb binary, crs string",
        ),
        spark.createDataFrame(
            [("basin", "basin-v1", box(104.99, 20.99, 105.01, 21.11).wkb, WGS84)],
            "basin_id string, basin_version string, geometry_wkb binary, crs string",
        ),
    )


def _evaluate(detection, inputs, config):
    policy = load_quality_policy(ROOT / "config/quality/silver_river_crossings.yaml")
    return evaluate_crossings(
        detection.candidates.localCheckpoint(eager=True),
        detection.rejected.localCheckpoint(eager=True),
        inputs,
        config,
        policy,
        pipeline_run_id="test-run",
    )


def _waterways(spark, *ways):
    return spark.createDataFrame(
        [
            (way, source, from_wkt(wkt).wkb if isinstance(wkt, str) else wkt, WGS84)
            for way, source, wkt in ways
        ],
        "waterway_osm_id string, waterway_object_id string, geometry_wkb binary, crs string",
    )


def test_routing_scope_includes_crossings_on_a_detour_outside_the_basin(spark):
    inputs = _inputs(
        spark,
        _road("detour-bridge", "LINESTRING (104.98 21.13, 105.02 21.13)", bridge=True),
        _road("detour-unknown", "LINESTRING (104.98 21.14, 105.02 21.14)"),
        _road("outside", "LINESTRING (104.98 21.15, 105.02 21.15)", bridge=True),
    )
    scope = box(104.99, 20.99, 105.01, 21.145).wkb
    config = _config()
    detection = detect_crossings(*inputs, config, routing_aoi_wkb=scope)
    policy = load_quality_policy(ROOT / "config/quality/silver_river_crossings.yaml")
    result = evaluate_crossings(
        detection.candidates.localCheckpoint(eager=True),
        detection.rejected.localCheckpoint(eager=True),
        inputs,
        config,
        policy,
        pipeline_run_id="routing-test",
        routing_aoi_wkb=scope,
    )
    assert {(row.road_edge_id, row.crossing_type) for row in result.accepted.collect()} == {
        ("detour-bridge", "bridge"), ("detour-unknown", "unknown"),
    }


def test_preserves_point_components_and_road_tag_evidence(spark):
    bridge = _road("bridge", "LINESTRING (104.98 21, 105.02 21)", bridge=True)
    inputs = _inputs(
        spark,
        bridge,
        bridge,
        _road("ford", "LINESTRING (104.98 21.01, 105.02 21.01)", ford=True),
        _road("tunnel", "LINESTRING (104.98 21.02, 105.02 21.02)", tunnel=True),
        _road("conflict", "LINESTRING (104.98 21.03, 105.02 21.03)", bridge=True, ford=True),
        _road("geometry", "LINESTRING (104.98 21.04, 105.02 21.04)"),
        _road("double", "LINESTRING (104.98 21.05, 105.02 21.05, 105.02 21.06, 104.98 21.06)"),
        _road("endpoint-west", "LINESTRING (104.99 21.07, 105 21.07)"),
        _road("endpoint-east", "LINESTRING (105 21.07, 105.01 21.07)"),
        _road("overlap", "LINESTRING (105 21.08, 105 21.09)"),
        _road(
            "mixed", "MULTILINESTRING ((104.98 21.095, 105.02 21.095), (105 21.096, 105 21.097))"
        ),
        _road("boundary", "LINESTRING (104.98 21.11, 105.02 21.11)"),
        _road("outside", "LINESTRING (105.01 21.10, 105 21.12, 104.98 21.14)"),
        _road("unreadable", b"not a geometry"),
        second_reach=True,
    )
    config = _config()
    detection = detect_crossings(*inputs, config)
    result = _evaluate(detection, inputs, config)
    assert not result.blocked

    rows = result.accepted.collect()
    assert len(rows) == 12
    assert len({row.crossing_id for row in rows}) == 12
    observed = {
        (row.road_edge_id, row.river_reach_id, round(from_wkb(bytes(row.geometry_wkb)).y, 3)): (
            row.crossing_type,
            row.quality_status,
        )
        for row in rows
    }
    assert observed == {
        ("bridge", "reach", 21.0): ("bridge", "warning"),
        ("bridge", "shared-reach", 21.0): ("bridge", "warning"),
        ("ford", "reach", 21.01): ("ford", "passed"),
        ("tunnel", "reach", 21.02): ("unknown", "warning"),
        ("conflict", "reach", 21.03): ("unknown", "warning"),
        ("geometry", "reach", 21.04): ("unknown", "warning"),
        ("double", "reach", 21.05): ("unknown", "warning"),
        ("double", "reach", 21.06): ("unknown", "warning"),
        ("endpoint-west", "reach", 21.07): ("unknown", "warning"),
        ("endpoint-east", "reach", 21.07): ("unknown", "warning"),
        ("mixed", "reach", 21.095): ("unknown", "warning"),
        ("boundary", "reach", 21.11): ("unknown", "warning"),
    }
    assert {row.deck_height_m for row in rows} == {None}
    assert {(row.waterway_osm_id, row.waterway_object_id) for row in rows} == {(None, None)}
    assert {
        (row.road_edge_id, tuple(row._dq_rule_ids))
        for row in result.rejected.select("road_edge_id", "_dq_rule_ids").collect()
    } == {
        ("overlap", ("crossing_line_overlap",)),
        ("mixed", ("crossing_line_overlap",)),
        ("unreadable", ("crossing_source_geometry",)),
    }
    assert detection.metrics["pairs_before_pruning"] > detection.metrics["intersecting_pairs"]
    assert detection.metrics["points_outside_aoi"] == 1
    assert detection.metrics["overlap_pairs"] == 2

    reordered = detect_crossings(*(frame.repartition(3) for frame in inputs), config)
    assert {row.crossing_id for row in reordered.candidates.select("crossing_id").collect()} == {
        row.crossing_id for row in rows
    }


def test_points_farther_than_tolerance_with_one_key_block_publish(spark):
    inputs = _inputs(
        spark,
        _road(
            "close", "LINESTRING (104.98 21.0501, 105.02 21.0501, 105.02 21.0502, 104.98 21.0502)"
        ),
    )
    config = _config(precision=3)
    result = _evaluate(detect_crossings(*inputs, config), inputs, config)

    assert result.blocked
    assert result.accepted.count() == 0
    conflicts = (
        result.rejected.filter("array_contains(_dq_rule_ids, 'crossing_key_conflict')")
        .select("crossing_id", "crossing_longitude", "crossing_latitude")
        .orderBy("crossing_latitude")
        .collect()
    )
    assert len({row.crossing_id for row in conflicts}) == 1
    assert [row.crossing_longitude for row in conflicts] == pytest.approx([105, 105])
    assert [row.crossing_latitude for row in conflicts] == pytest.approx([21.0501, 21.0502])


def test_mixed_crs_blocks_and_retains_independent_overlap_evidence(spark):
    inputs = _inputs(
        spark,
        _road("wrong-crs", "LINESTRING (104.98 21, 105.02 21)", crs="EPSG:3857"),
        _road("overlap", "LINESTRING (105 21.08, 105 21.09)"),
    )
    config = _config()
    result = _evaluate(detect_crossings(*inputs, config), inputs, config)

    assert result.blocked
    assert {
        (row.road_edge_id, tuple(row._dq_rule_ids))
        for row in result.rejected.select("road_edge_id", "_dq_rule_ids").collect()
    } == {
        ("wrong-crs", ("crossing_input_crs",)),
        ("overlap", ("crossing_line_overlap",)),
    }


def test_validate_requires_pinned_fks_and_versions(spark):
    from pyspark.sql import functions as F

    inputs = _inputs(
        spark,
        _road("missing-reference", "LINESTRING (104.98 21, 105.02 21)"),
        _road("wrong-basin-version", "LINESTRING (104.98 21.02, 105.02 21.02)"),
        _road("valid", "LINESTRING (104.98 21.03, 105.02 21.03)"),
    )
    config = _config()
    detection = detect_crossings(*inputs, config)
    candidates = detection.candidates.withColumn(
        "basin_version",
        F.when(F.col("road_edge_id") == "wrong-basin-version", "another-basin-version").otherwise(
            F.col("basin_version")
        ),
    )
    policy = load_quality_policy(ROOT / "config/quality/silver_river_crossings.yaml")
    result = evaluate_crossings(
        candidates,
        detection.rejected,
        (inputs[0].filter("road_edge_id <> 'missing-reference'"), *inputs[1:]),
        config,
        policy,
        pipeline_run_id="test-run",
        input_versions=("road-v1", "river-v1", "basin-v1"),
    )

    assert result.blocked
    assert result.accepted.count() == 0
    assert {
        (row.road_edge_id, tuple(row._dq_rule_ids))
        for row in result.rejected.select("road_edge_id", "_dq_rule_ids").collect()
    } == {
        ("missing-reference", ("crossing_fk",)),
        ("wrong-basin-version", ("crossing_input_version",)),
    }


def test_osm_only_crossings_require_road_evidence_and_choose_one_way_per_position(spark):
    inputs = _inputs(
        spark,
        _road("bridge", "LINESTRING (105.001 21, 105.005 21)", bridge=True, source="osm-pin"),
        _road("ford", "LINESTRING (105.001 21.01, 105.005 21.01)", ford=True, source="osm-pin"),
        _road("unknown", "LINESTRING (105.001 21.02, 105.005 21.02)", source="osm-pin"),
        _road("tunnel", "LINESTRING (105.001 21.03, 105.005 21.03)", tunnel=True, source="osm-pin"),
        _road(
            "conflict",
            "LINESTRING (105.001 21.04, 105.005 21.04)",
            bridge=True,
            ford=True,
            source="osm-pin",
        ),
    )
    osm = _waterways(
        spark,
        ("20", "osm-pin", "LINESTRING (105.002 20.95, 105.002 21.15)"),
        ("10", "osm-pin", "LINESTRING (105.002 20.95, 105.002 21.15)"),
        ("30", "osm-pin", "LINESTRING (105.003 20.95, 105.003 21.005)"),
        ("40", "other-pin", "LINESTRING (105.004 20.95, 105.004 21.15)"),
        ("50", "osm-pin", b"invalid WKB"),
    )
    config = _config(osm=True)
    detection = detect_crossings(*inputs, config, osm_waterways=osm, river_version="river-v1")
    result = _evaluate(detection, (*inputs, osm), config)

    assert not result.blocked
    assert detection.metrics["osm_same_position_duplicates"] == 2
    assert detection.metrics["osm_candidates"] == 3
    assert {
        (
            row.road_edge_id,
            row.crossing_type,
            row.river_reach_id,
            row.river_version,
            row.waterway_osm_id,
            row.waterway_object_id,
        )
        for row in result.accepted.collect()
    } == {
        ("bridge", "bridge", None, "river-v1", "10", "osm-pin"),
        ("bridge", "bridge", None, "river-v1", "30", "osm-pin"),
        ("ford", "ford", None, "river-v1", "10", "osm-pin"),
    }
    rejected = result.rejected.select("record_kind", "waterway_osm_id", "_dq_rule_ids").collect()
    assert [(row.record_kind, row.waterway_osm_id, row._dq_rule_ids) for row in rejected] == [
        ("osm", "50", ["crossing_source_geometry"]),
    ]


def test_osm_suppression_requires_a_unique_reciprocal_hydro_match(spark):
    inputs = _inputs(
        spark,
        _road("unique", "LINESTRING (104.99 21, 105.01 21)", bridge=True, source="osm-pin"),
        _road("ambiguous", "LINESTRING (104.99 21.01, 105.01 21.01)", ford=True, source="osm-pin"),
        _road("untagged", "LINESTRING (104.99 21.02, 105.01 21.02)", source="osm-pin"),
    )
    osm = _waterways(
        spark,
        ("10", "osm-pin", "LINESTRING (105.00008 20.99, 105.00008 21.03)"),
        ("20", "osm-pin", "LINESTRING (104.99992 21.005, 104.99992 21.015)"),
        ("30", "osm-pin", "LINESTRING (105.003 20.99, 105.003 21.005)"),
    )
    detection = detect_crossings(*inputs, _config(osm=True), osm_waterways=osm)

    assert detection.metrics["osm_hydro_duplicates_suppressed"] == 1
    assert {
        (row.road_edge_id, row.crossing_type, row.river_reach_id, row.waterway_osm_id)
        for row in detection.candidates.collect()
    } == {
        ("unique", "bridge", "reach", None),
        ("unique", "bridge", None, "30"),
        ("ambiguous", "ford", "reach", None),
        ("ambiguous", "ford", None, "10"),
        ("ambiguous", "ford", None, "20"),
        ("untagged", "unknown", "reach", None),
    }


def test_distinct_osm_points_with_one_key_block_publish(spark):
    inputs = _inputs(
        spark,
        _road("bridge", "LINESTRING (104.99 21, 105.01 21)", bridge=True, source="osm-pin"),
    )
    osm = _waterways(
        spark,
        (
            "10",
            "osm-pin",
            (
                "MULTILINESTRING ((105.00008 20.99, 105.00008 21.03), "
                "(105.00010 20.99, 105.00010 21.03))"
            ),
        ),
    )
    config = _config(precision=3, osm=True)
    detection = detect_crossings(*inputs, config, osm_waterways=osm)
    result = _evaluate(detection, (*inputs, osm), config)

    assert detection.metrics["osm_same_position_duplicates"] == 0
    assert detection.metrics["osm_hydro_duplicates_suppressed"] == 0
    assert result.blocked
    conflicts = (
        result.rejected.filter("array_contains(_dq_rule_ids, 'crossing_key_conflict')")
        .select("crossing_id", "waterway_osm_id", "crossing_longitude")
        .orderBy("crossing_longitude")
        .collect()
    )
    assert len({row.crossing_id for row in conflicts}) == 1
    assert [row.waterway_osm_id for row in conflicts] == ["10", "10"]
    assert [row.crossing_longitude for row in conflicts] == pytest.approx([105.00008, 105.00010])


def test_osm_quality_checks_the_exact_source_way_and_road_object(spark):
    from pyspark.sql import functions as F

    inputs = _inputs(
        spark,
        _road("bridge", "LINESTRING (105.001 21, 105.005 21)", bridge=True, source="osm-pin"),
        _road("ford", "LINESTRING (105.001 21.01, 105.005 21.01)", ford=True, source="osm-pin"),
    )
    osm = _waterways(
        spark,
        ("10", "osm-pin", "LINESTRING (105.002 20.99, 105.002 21.03)"),
        ("10", "other-pin", "LINESTRING (105.002 20.99, 105.002 21.03)"),
    )
    config = _config(osm=True)
    detection = detect_crossings(*inputs, config, osm_waterways=osm)
    candidates = detection.candidates.withColumn(
        "waterway_object_id",
        F.when(F.col("road_edge_id") == "bridge", "other-pin").otherwise(
            F.col("waterway_object_id")
        ),
    ).withColumn(
        "waterway_osm_id",
        F.when(F.col("road_edge_id") == "ford", "nonexistent").otherwise(F.col("waterway_osm_id")),
    )
    result = _evaluate(
        SimpleNamespace(candidates=candidates, rejected=detection.rejected), (*inputs, osm), config
    )

    assert result.blocked
    assert {
        row.road_edge_id
        for row in result.rejected.filter("array_contains(_dq_rule_ids, 'crossing_fk')").collect()
    } == {"bridge", "ford"}
