from datetime import UTC, datetime

from flashflood_data.shared.spark.models import PinnedSnapshot


def test_accepts_only_quality_audited_snapshot_for_successful_run():
    from flashflood_data.pipelines.silver_road_routing_profile.runtime import audited_pins

    refs = [
        {
            "table_name": "catalog.silver.dim_road_edge",
            "iceberg_snapshot_id": 2,
            "role": "output",
            "quality_status": "warning",
        },
        {
            "table_name": "silver.dim_road_edge",
            "iceberg_snapshot_id": 3,
            "role": "output",
            "quality_status": "failed",
        },
        {
            "table_name": "bronze.osm_feature_raw",
            "iceberg_snapshot_id": 4,
            "role": "input",
            "quality_status": "passed",
        },
    ]
    run = {"status": "succeeded_with_warning", "published_at": datetime.now(UTC)}
    assert audited_pins(run, refs, "output") == (PinnedSnapshot("silver.dim_road_edge", 2),)
    assert audited_pins(run, refs, "input") == (PinnedSnapshot("bronze.osm_feature_raw", 4),)
    assert audited_pins({**run, "status": "failed"}, refs, "output") == ()


def test_logical_versions_allow_duplicate_raster_tables_with_separate_snapshot_ids():
    from flashflood_data.pipelines.silver_road_routing_profile.config import RoutingProfileConfig
    from flashflood_data.pipelines.silver_road_routing_profile.plan import routing_versions

    config = RoutingProfileConfig(vehicle_profiles={"car": {"speed_kmh_by_class": {}}})
    edge = PinnedSnapshot("silver.dim_road_edge", 1)
    raster = PinnedSnapshot("bronze.raster_coverage", 2)
    other = PinnedSnapshot("bronze.raster_coverage", 3)
    first = routing_versions((edge, raster), "road-1", config)
    second = routing_versions((edge, raster, other), "road-1", config)
    assert second != first
    assert routing_versions((other, edge, raster), "road-1", config) == second


def test_mountain_tiles_bind_to_audited_road_scope_and_current_parsed_revision():
    from datetime import timedelta

    from flashflood_data.pipelines.silver_road_routing_profile.runtime import (
        select_mountain_objects,
    )

    retrieved = datetime(2026, 1, 1, tzinfo=UTC)
    originals = [
        {
            "object_id": "old",
            "selection_json": '{"routing_aoi_version":"scope-a"}',
            "retrieved_at": retrieved,
            "first_seen_at": retrieved,
        },
        {
            "object_id": "other",
            "selection_json": '{"routing_aoi_version":"scope-b"}',
            "retrieved_at": retrieved + timedelta(days=2),
            "first_seen_at": retrieved,
        },
        {
            "object_id": "new",
            "selection_json": '{"routing_aoi_version":"scope-a"}',
            "retrieved_at": retrieved + timedelta(days=1),
            "first_seen_at": retrieved,
        },
        {
            "object_id": "unparsed",
            "selection_json": '{"routing_aoi_version":"scope-a"}',
            "retrieved_at": retrieved + timedelta(days=3),
            "first_seen_at": retrieved,
        },
    ]
    coverage = [{"object_id": key, "quality_status": "passed"} for key in ("old", "other", "new")]
    selected = select_mountain_objects(originals, coverage, "scope-a")
    assert [row["object_id"] for row in selected] == ["new"]
