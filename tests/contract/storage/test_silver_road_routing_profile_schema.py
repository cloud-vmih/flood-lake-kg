from flashflood_data.pipelines.silver_road_routing_profile.schemas import TABLE_KEYS
from flashflood_data.storage.iceberg_schemas import table_schema


def test_routing_versions_are_independent_and_travel_costs_are_nullable():
    terrain_table = ("silver", "road_edge_terrain")
    travel_table = ("silver", "road_edge_travel_profile")
    terrain = table_schema(terrain_table)
    travel = table_schema(travel_table)

    assert TABLE_KEYS[terrain_table] == ("road_edge_id", "road_version", "terrain_version")
    assert TABLE_KEYS[travel_table] == (
        "road_edge_id",
        "road_version",
        "direction",
        "vehicle_profile_id",
        "routing_profile_version",
    )
    assert all(not terrain.field(field).nullable for field in TABLE_KEYS[terrain_table])
    assert all(not travel.field(field).nullable for field in TABLE_KEYS[travel_table])
    assert terrain.field("ascent_m").nullable
    assert terrain.field("profile_samples_json").nullable
    assert terrain.field("mountain_fraction").nullable
    assert not terrain.field("mountain_coverage_fraction").nullable
    assert travel.field("base_travel_time_s").nullable
    assert travel.field("adjusted_travel_time_s").nullable
    assert not travel.field("terrain_version").nullable
