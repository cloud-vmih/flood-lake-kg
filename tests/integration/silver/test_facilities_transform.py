"""Spark/Sedona fixtures for facility normalization and basin linking."""

from datetime import datetime, timezone
from pathlib import Path
import struct

import pytest

pytest.importorskip("pyspark", reason="Facilities transform requires the Spark runtime")

from pyspark.sql import SparkSession

from flashflood_data.pipelines.silver_facilities.config import load_facilities_config
from flashflood_data.pipelines.silver_facilities.quality import (
    compile_facilities_quality_plans,
    evaluate_facilities,
    facility_publish_frame,
)
from flashflood_data.pipelines.silver_facilities.transform import (
    build_facilities,
    link_facilities,
    mark_duplicate_candidates,
)
from flashflood_data.shared.quality.policy import load_quality_policy


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder
        .master("local[2]")
        .appName("silver-facilities-transform-test")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.extensions", "org.apache.sedona.sql.SedonaSqlExtensions")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.kryo.registrator", "org.apache.sedona.core.serde.SedonaKryoRegistrator")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture(scope="module")
def config():
    root = Path(__file__).resolve().parents[3]
    return load_facilities_config(root / "config/pipelines/silver/facilities.yaml")


@pytest.fixture(scope="module")
def policy():
    root = Path(__file__).resolve().parents[3]
    config = load_facilities_config(root / "config/pipelines/silver/facilities.yaml")
    return load_quality_policy(root / config.quality_policy_path)


def _point_wkb(x, y):
    return struct.pack("<BIdd", 1, 1, x, y)


def _box_wkb(min_x, min_y, max_x, max_y):
    coordinates = [
        (min_x, min_y), (max_x, min_y), (max_x, max_y),
        (min_x, max_y), (min_x, min_y),
    ]
    return (
        struct.pack("<BII", 1, 3, 1)
        + struct.pack("<I", len(coordinates))
        + b"".join(struct.pack("<dd", x, y) for x, y in coordinates)
    )


def test_facilities_are_filtered_normalized_and_linked_to_all_intersecting_basins(spark, config, policy):
    now = datetime(2026, 1, 1, tzinfo=timezone.utc)
    osm = spark.createDataFrame(
        [
            ("osm-r1", "node", "100", '{"amenity":"hospital","name":"Clinic A"}', _point_wkb(0.5, 0.5), "EPSG:4326", [0.5, 0.5, 0.5, 0.5], now),
            ("osm-r1", "way", "200", '{"amenity":"shelter","name":"Shelter B"}', _box_wkb(0.1, 0.1, 0.2, 0.2), "EPSG:4326", [0.1, 0.1, 0.2, 0.2], now),
            ("osm-r1", "node", "300", '{"shop":"mall","name":"Drop me"}', _point_wkb(0.3, 0.3), "EPSG:4326", [0.3, 0.3, 0.3, 0.3], now),
            ("osm-r1", "node", "400", '{"amenity":"hospital"}', None, "EPSG:4326", None, now),
        ],
        "object_id STRING, osm_type STRING, osm_id STRING, tags_json STRING, geometry_wkb BINARY, crs STRING, bbox_wgs84 ARRAY<DOUBLE>, source_retrieved_at TIMESTAMP",
    )
    aoi = spark.createDataFrame([(_box_wkb(0, 0, 1, 1),)], "geometry BINARY")

    candidates = build_facilities(osm, config, aoi=aoi, policy_id=policy.policy_id)
    quality = evaluate_facilities(
        mark_duplicate_candidates(candidates),
        compile_facilities_quality_plans(policy, config.allowed_facility_types).facilities,
        pipeline_run_id="facility-transform-test",
    )
    rows = quality.accepted.orderBy("facility_id").collect()
    rejected = quality.rejected.collect()

    assert {row.facility_type for row in rows} == {"healthcare", "shelter"}
    hospital = next(row for row in rows if row.facility_type == "healthcare")
    assert hospital.name == "Clinic A"
    assert hospital.capacity is None
    assert hospital.source_object_id == "osm-r1"
    assert len(rejected) == 1
    assert rejected[0]["_dq_rule_ids"] == ["facility_geometry_valid"]
    assert set(facility_publish_frame(quality.accepted).columns) == {
        "facility_id", "facility_version", "facility_type", "name", "geometry_wkb",
        "crs", "capacity", "criticality_level", "source_object_id", "valid_from",
        "valid_to", "is_current",
    }

    basins = spark.createDataFrame(
        [
            ("b-west", "v1", _box_wkb(0, 0, 0.5, 1), [0.0, 0.0, 0.5, 1.0]),
            ("b-east", "v1", _box_wkb(0.5, 0, 1, 1), [0.5, 0.0, 1.0, 1.0]),
        ],
        "basin_id STRING, basin_version STRING, geometry_wkb BINARY, bbox_wgs84 ARRAY<DOUBLE>",
    )
    relations = link_facilities(quality.accepted, basins, config).collect()
    hospital_relations = [row for row in relations if row.facility_id == hospital.facility_id]
    assert {row.basin_id for row in hospital_relations} == {"b-west", "b-east"}
    assert all(row.spatial_relation == "intersects" for row in hospital_relations)


def test_no_mapped_osm_features_produces_an_empty_frame_not_a_missing_crs_error(
    spark, config, policy
):
    osm = spark.createDataFrame(
        [],
        "object_id STRING, osm_type STRING, osm_id STRING, tags_json STRING, "
        "geometry_wkb BINARY, crs STRING, bbox_wgs84 ARRAY<DOUBLE>, "
        "source_retrieved_at TIMESTAMP",
    )
    aoi = spark.createDataFrame([(_box_wkb(0, 0, 1, 1),)], "geometry BINARY")

    facilities = build_facilities(osm, config, aoi=aoi, policy_id=policy.policy_id)

    assert facilities.count() == 0


def test_duplicate_node_and_way_are_warned_but_kept_separate(spark, config, policy):
    now = datetime(2026, 1, 1, tzinfo=timezone.utc)
    same_geometry = _box_wkb(0.4, 0.4, 0.6, 0.6)
    osm = spark.createDataFrame(
        [
            ("osm-r1", "node", "501", '{"amenity":"hospital","name":"Central Clinic"}', _point_wkb(0.5, 0.5), "EPSG:4326", [0.5, 0.5, 0.5, 0.5], now),
            ("osm-r1", "way", "502", '{"amenity":"hospital","name":" central clinic "}', same_geometry, "EPSG:4326", [0.4, 0.4, 0.6, 0.6], now),
        ],
        "object_id STRING, osm_type STRING, osm_id STRING, tags_json STRING, geometry_wkb BINARY, crs STRING, bbox_wgs84 ARRAY<DOUBLE>, source_retrieved_at TIMESTAMP",
    )
    aoi = spark.createDataFrame([(_box_wkb(0, 0, 1, 1),)], "geometry BINARY")
    normalized = build_facilities(osm, config, aoi=aoi, policy_id=policy.policy_id)
    marked = mark_duplicate_candidates(normalized)
    outcome = evaluate_facilities(
        marked,
        compile_facilities_quality_plans(policy, config.allowed_facility_types).facilities,
        pipeline_run_id="facility-duplicate-test",
    )

    warning = next(item for item in outcome.findings if item.rule_id == "facility_possible_duplicate")
    assert warning.status == "failed"
    assert warning.failed_row_count == 2
    assert outcome.accepted.count() == 2
    assert outcome.accepted.select("facility_id").distinct().count() == 2
    assert set(facility_publish_frame(outcome.accepted).columns).isdisjoint(
        {"_source_osm_type", "_dq_duplicate_candidate"}
    )


def test_missing_or_unknown_crs_is_fatal(spark, config, policy):
    now = datetime(2026, 1, 1, tzinfo=timezone.utc)
    for crs in (None, "EPSG:999999999"):
        osm = spark.createDataFrame(
            [("osm-r1", "node", "601", '{"amenity":"hospital"}', _point_wkb(0.5, 0.5), crs, [0.5, 0.5, 0.5, 0.5], now)],
            "object_id STRING, osm_type STRING, osm_id STRING, tags_json STRING, geometry_wkb BINARY, crs STRING, bbox_wgs84 ARRAY<DOUBLE>, source_retrieved_at TIMESTAMP",
        )
        aoi = spark.createDataFrame([(_box_wkb(0, 0, 1, 1),)], "geometry BINARY")
        with pytest.raises(ValueError, match="CRS"):
            build_facilities(osm, config, aoi=aoi, policy_id=policy.policy_id).count()


def test_revision_selection_rejects_equal_authority_timestamps(spark):
    from flashflood_data.pipelines.silver_facilities.reader import _authoritative_objects

    now = datetime(2026, 1, 2, tzinfo=timezone.utc)
    inventory = spark.createDataFrame(
        [
            ("object-a", "geofabrik_vietnam_snapshot", "available", "2026-01-01T00:00:00Z", None, now, now),
            ("object-b", "geofabrik_vietnam_snapshot", "available", "2026-01-01T00:00:00Z", None, now, now),
        ],
        "object_id STRING, source_id STRING, status STRING, provider_issued_at STRING, available_at STRING, retrieved_at TIMESTAMP, first_seen_at TIMESTAMP",
    )

    with pytest.raises(ValueError, match="authority is ambiguous"):
        _authoritative_objects(inventory, "geofabrik_vietnam_snapshot")
