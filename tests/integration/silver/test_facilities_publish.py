"""Spark quality and output projection checks for the facilities publish stage."""

from pathlib import Path
import struct
from datetime import datetime, timezone

import pytest

pytest.importorskip("pyspark", reason="Facilities quality integration requires the Spark runtime")

from pyspark.sql import SparkSession

from flashflood_data.pipelines.silver_facilities.config import load_facilities_config
from flashflood_data.pipelines.silver_facilities.quality import (
    compile_facilities_quality_plans,
    evaluate_facility_basin,
    facility_basin_publish_frame,
    prepare_facility_basin_quality_frame,
)
from flashflood_data.shared.quality.policy import load_quality_policy


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder
        .master("local[2]")
        .appName("silver-facilities-quality-test")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.extensions", "org.apache.sedona.sql.SedonaSqlExtensions")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.kryo.registrator", "org.apache.sedona.core.serde.SedonaKryoRegistrator")
        .getOrCreate()
    )
    yield session
    session.stop()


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


def test_orphan_facility_basin_relation_blocks_publish(spark):
    root = Path(__file__).resolve().parents[3]
    config = load_facilities_config(root / "config/pipelines/silver/facilities.yaml")
    policy = load_quality_policy(root / config.quality_policy_path)
    plan = compile_facilities_quality_plans(policy, config.allowed_facility_types).relations

    facilities = spark.createDataFrame(
        [("known", "v1", _point_wkb(0.2, 0.2), "EPSG:4326")],
        "facility_id STRING, facility_version STRING, geometry_wkb BINARY, crs STRING",
    )
    basins = spark.createDataFrame(
        [("basin-1", "b1", _box_wkb(0, 0, 1, 1), [0.0, 0.0, 1.0, 1.0], "EPSG:4326")],
        "basin_id STRING, basin_version STRING, geometry_wkb BINARY, bbox_wgs84 ARRAY<DOUBLE>, crs STRING",
    )
    relations = spark.createDataFrame(
        [("missing", "v1", "basin-1", "b1", "v1", "within", None, None, "passed")],
        "facility_id STRING, facility_version STRING, basin_id STRING, basin_version STRING, geometry_processing_version STRING, spatial_relation STRING, distance_to_stream_m DOUBLE, distance_to_outlet_m DOUBLE, quality_status STRING",
    )

    checked = prepare_facility_basin_quality_frame(relations, facilities, basins)
    outcome = evaluate_facility_basin(checked, plan, pipeline_run_id="test-run")

    assert outcome.blocked is True
    foreign_key = next(f for f in outcome.findings if f.rule_id == "facility_basin_foreign_keys_exist")
    assert foreign_key.failed_row_count == 1


def test_empty_facility_quality_frame_is_validated_as_no_data(spark):
    from flashflood_data.pipelines.silver_facilities.quality import evaluate_facilities

    root = Path(__file__).resolve().parents[3]
    config = load_facilities_config(root / "config/pipelines/silver/facilities.yaml")
    policy = load_quality_policy(root / config.quality_policy_path)
    plan = compile_facilities_quality_plans(policy, config.allowed_facility_types).facilities
    empty = spark.createDataFrame(
        [],
        "facility_id STRING, facility_version STRING, facility_type STRING, name STRING, "
        "geometry_wkb BINARY, crs STRING, capacity INT, criticality_level INT, "
        "source_object_id STRING, valid_from TIMESTAMP, valid_to TIMESTAMP, is_current BOOLEAN, "
        "_source_osm_type STRING, _dq_geometry_valid BOOLEAN, _dq_duplicate_candidate BOOLEAN",
    )

    outcome = evaluate_facilities(empty, plan, pipeline_run_id="empty-facilities")

    assert outcome.blocked is False
    assert outcome.accepted.count() == 0
    assert {finding.failed_row_count for finding in outcome.findings} == {0}


def test_relation_publish_projection_has_exact_contract_columns(spark):
    from flashflood_data.pipelines.silver_facilities.quality import FACILITY_BASIN_COLUMNS

    relations = spark.createDataFrame(
        [("f", "v", "b", "bv", "geom-v1", "within", None, None, "passed")],
        "facility_id STRING, facility_version STRING, basin_id STRING, basin_version STRING, geometry_processing_version STRING, spatial_relation STRING, distance_to_stream_m DOUBLE, distance_to_outlet_m DOUBLE, quality_status STRING",
    )

    output = facility_basin_publish_frame(relations, overall_status="warning")
    assert tuple(output.columns) == FACILITY_BASIN_COLUMNS
    assert output.first().quality_status == "warning"


def test_new_policy_version_closes_previous_current_facility_version(spark):
    from flashflood_data.pipelines.silver_facilities.spark_job import (
        _retire_superseded_facilities,
    )

    schema = (
        "facility_id STRING, facility_version STRING, facility_type STRING, name STRING, "
        "geometry_wkb BINARY, crs STRING, capacity INT, criticality_level INT, "
        "source_object_id STRING, valid_from TIMESTAMP, valid_to TIMESTAMP, is_current BOOLEAN"
    )
    valid_from = datetime(2026, 1, 1, tzinfo=timezone.utc)
    existing = spark.createDataFrame(
        [("facility-a", "policy-v1", "healthcare", "Clinic", _point_wkb(0.2, 0.2), "EPSG:4326", None, None, "osm-a", valid_from, None, True)],
        schema,
    )
    incoming = spark.createDataFrame(
        [("facility-a", "policy-v2", "healthcare", "Clinic", _point_wkb(0.2, 0.2), "EPSG:4326", None, None, "osm-a", valid_from, None, True)],
        schema,
    )

    result = _retire_superseded_facilities(
        existing, incoming, datetime(2026, 2, 1, tzinfo=timezone.utc)
    ).orderBy("facility_version").collect()

    assert [(row.facility_version, row.is_current) for row in result] == [
        ("policy-v1", False),
        ("policy-v2", True),
    ]
    assert result[0].valid_to > result[0].valid_from
