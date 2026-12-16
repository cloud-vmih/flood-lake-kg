from pathlib import Path

import pytest

from flashflood_data.shared.spark.models import PinnedSnapshot


def test_interior_climb_and_supported_grade():
    from flashflood_data.pipelines.silver_road_routing_profile.terrain import summarize_elevation

    result = summarize_elevation([(0, 100), (40, 108), (80, 100)], support_m=30)
    assert result["start_elevation_m"] == result["end_elevation_m"] == 100
    assert result["ascent_m"] == result["descent_m"] == 8
    assert result["forward_uphill_grade_p95_pct"] == result["reverse_uphill_grade_p95_pct"] == 20
    assert result["dem_coverage_fraction"] == 1


def test_partial_dem_never_bridges_missing_samples():
    from flashflood_data.pipelines.silver_road_routing_profile.terrain import summarize_elevation

    result = summarize_elevation([(0, 100), (30, 110), (60, None), (90, 130)], support_m=30)
    assert result["dem_supported_length_m"] == 30
    assert result["ascent_m"] == 10
    assert result["dem_coverage_fraction"] == pytest.approx(1 / 3)
    assert "partial_dem_coverage" in result["quality_flags"]


@pytest.mark.parametrize("structure", ["bridge", "tunnel"])
def test_terrain_does_not_treat_dem_as_structure_grade(structure):
    from flashflood_data.pipelines.silver_road_routing_profile.terrain import summarize_elevation

    result = summarize_elevation([(0, 100), (50, 120)], support_m=30, structure=structure)
    assert result["end_elevation_m"] is None
    assert result["forward_uphill_grade_p95_pct"] is None
    assert f"{structure}_grade_unknown" in result["quality_flags"]


def test_short_interval_does_not_create_unsupported_grade():
    from flashflood_data.pipelines.silver_road_routing_profile.terrain import summarize_elevation

    result = summarize_elevation([(0, 100), (12, 140)], support_m=30)
    assert result["end_elevation_m"] == 140
    assert result["ascent_m"] is None
    assert result["forward_uphill_grade_p95_pct"] is None
    assert "short_dem_support" in result["quality_flags"]


def test_mountain_pixels_leave_nodata_out_of_denominator(tmp_path):
    import numpy as np
    import rasterio
    from rasterio.transform import from_origin
    from shapely.geometry import LineString

    from flashflood_data.pipelines.silver_river.dem import DemTile
    from flashflood_data.pipelines.silver_road_routing_profile.mountain import mountain_metrics
    from flashflood_data.pipelines.silver_road_routing_profile.raster import RasterSampler

    raster = tmp_path / "mountain.tif"
    with rasterio.open(
        raster,
        "w",
        driver="GTiff",
        width=4,
        height=1,
        count=1,
        dtype="uint8",
        crs="EPSG:32648",
        transform=from_origin(500000, 100, 100, 100),
        nodata=255,
    ) as dst:
        dst.write(np.array([[7, 0, 255, 1]], dtype=np.uint8), 1)

    tile = DemTile("fixture", str(raster), 1, (104.99, 0, 105.01, 0.1), "0" * 64)
    with RasterSampler((tile,), "EPSG:32648") as sampler:
        metrics = mountain_metrics(
            LineString([(500000, 50), (500400, 50)]), sampler, mountain_values=(1, 7)
        )
    assert metrics["mountain_coverage_fraction"] == pytest.approx(0.75)
    assert metrics["mountain_fraction"] == pytest.approx(2 / 3)


def test_eta_is_based_on_length_and_class_speed_with_explicit_provenance():
    from flashflood_data.pipelines.silver_road_routing_profile.config import (
        SpeedEstimate,
        VehicleProfile,
    )
    from flashflood_data.pipelines.silver_road_routing_profile.speed import build_direction

    profile = VehicleProfile(
        speed_kmh_by_class={
            "primary": SpeedEstimate(kmh=40, source="fixture", kind="assumed"),
            "service": SpeedEstimate(kmh=10, source="fixture", kind="assumed"),
        },
        default_allowed_classes=("primary", "service"),
    )
    first = build_direction(
        {"length_m": 1600, "highway_class": "primary"}, {}, {}, profile, "forward"
    )
    second = build_direction(
        {"length_m": 800, "highway_class": "service"}, {}, {}, profile, "forward"
    )
    assert first["base_travel_time_s"] == 144
    assert second["base_travel_time_s"] > 144
    assert first["speed_source"] == "assumed:fixture"


@pytest.mark.parametrize(
    ("surface", "direction", "expected_seconds"),
    [
        ("gravel", "forward", 150),
        ("unpaved", "forward", 120 / 0.85),
        ("asphalt", "forward", 120),
        (None, "forward", 120),
        ("gravel", "reverse", None),
    ],
)
def test_son_la_car_profile_adjusts_eta_on_supported_surfaces(surface, direction, expected_seconds):
    from flashflood_data.pipelines.silver_road_routing_profile.config import (
        CONFIG_PATH,
        load_config,
    )
    from flashflood_data.pipelines.silver_road_routing_profile.speed import build_direction

    profile = load_config(Path(__file__).resolve().parents[4] / CONFIG_PATH).vehicle_profiles["car"]
    edge = {"length_m": 500, "highway_class": "service", "surface": surface, "oneway": True}
    result = build_direction(edge, {"smoothness": "bad"}, {}, profile, direction)

    if expected_seconds is None:
        assert result["access_status"] == "prohibited"
        assert result["adjusted_travel_time_s"] is None
    else:
        assert result["adjusted_travel_time_s"] == pytest.approx(expected_seconds / 0.80)
        assert result["base_travel_time_s"] == 120
        if surface in {"gravel", "unpaved"}:
            assert result["adjustment_sources"] == ["son_la_surface_assumed_v1", "son_la_smoothness_assumed_v1"]


def test_direction_uses_provider_tag_orientation_and_vehicle_access():
    from flashflood_data.pipelines.silver_road_routing_profile.config import (
        SpeedEstimate,
        VehicleProfile,
    )
    from flashflood_data.pipelines.silver_road_routing_profile.speed import build_direction

    profile = VehicleProfile(
        speed_kmh_by_class={"primary": SpeedEstimate(kmh=60, source="fixture", kind="assumed")},
        default_allowed_classes=("primary",),
    )
    edge = {"length_m": 1600, "highway_class": "primary", "oneway": True}
    tags = {
        "oneway": "-1",
        "access": "no",
        "motorcar:backward": "yes",
        "maxspeed:backward": "25 mph",
    }
    forward = build_direction(edge, tags, {}, profile, "forward")
    reverse = build_direction(edge, tags, {}, profile, "reverse")

    assert forward["access_status"] == "allowed"
    assert forward["base_speed_kmh"] == pytest.approx(40.2336)
    assert reverse["access_status"] == "prohibited"
    assert reverse["base_travel_time_s"] is None


def test_direction_surfaces_unsupported_and_conditional_tags():
    from flashflood_data.pipelines.silver_road_routing_profile.config import (
        SpeedEstimate,
        VehicleProfile,
    )
    from flashflood_data.pipelines.silver_road_routing_profile.speed import build_direction

    profile = VehicleProfile(
        speed_kmh_by_class={"primary": SpeedEstimate(kmh=60, source="fixture", kind="assumed")},
        default_allowed_classes=("primary",),
    )
    edge = {"length_m": 1600, "highway_class": "primary"}
    row = build_direction(edge, {"maxspeed": "signals"}, {}, profile, "forward")
    assert row["base_speed_kmh"] == 60
    assert "maxspeed_unrecognized" in row["quality_flags"]

    row = build_direction(edge, {"motorcar:conditional": "no @ (Mo-Fr)"}, {}, profile, "forward")
    assert row["access_status"] == "unknown"
    assert "access_conditional" in row["quality_flags"]


def test_profile_version_changes_independently_from_terrain():
    from flashflood_data.pipelines.silver_road_routing_profile.config import (
        RoutingProfileConfig,
        SpeedEstimate,
        VehicleProfile,
    )
    from flashflood_data.pipelines.silver_road_routing_profile.plan import routing_versions

    snapshots = tuple(
        PinnedSnapshot(table, ix)
        for ix, table in enumerate(
            ("silver.dim_road_edge", "bronze.raster_coverage", "bronze.osm_feature_raw"), 1
        )
    )
    first = RoutingProfileConfig(
        vehicle_profiles={
            "car": VehicleProfile(
                speed_kmh_by_class={
                    "primary": SpeedEstimate(kmh=40, source="fixture", kind="assumed")
                }
            )
        }
    )
    second = RoutingProfileConfig(
        vehicle_profiles={
            "car": VehicleProfile(
                speed_kmh_by_class={
                    "primary": SpeedEstimate(kmh=50, source="fixture", kind="assumed")
                }
            )
        }
    )
    terrain1, travel1 = routing_versions(snapshots, "road-v1", first)
    terrain2, travel2 = routing_versions(snapshots, "road-v1", second)
    assert terrain1 == terrain2
    assert travel1 != travel2
    assert routing_versions(snapshots, "road-v2", second)[0] != terrain1


def test_profile_samples_keep_fractional_station_and_gap():
    import json

    from flashflood_data.pipelines.silver_road_routing_profile.terrain import summarize_elevation

    samples = [(0, 100), (30, 104), (60, None), (120, 103)]
    result = summarize_elevation(samples, support_m=30)
    assert json.loads(result["profile_samples_json"]) == [
        [0, 100],
        [0.25, 104],
        [0.5, None],
        [1, 103],
    ]


def test_terrain_masks_nodata_pixels_between_valid_sample_stations(tmp_path):
    import json

    import numpy as np
    import rasterio
    from rasterio.transform import from_origin
    from shapely.geometry import LineString

    from flashflood_data.pipelines.silver_river.dem import DemTile
    from flashflood_data.pipelines.silver_road_routing_profile.raster import RasterSampler
    from flashflood_data.pipelines.silver_road_routing_profile.terrain import sample_line

    raster = tmp_path / "dem.tif"
    with rasterio.open(
        raster,
        "w",
        driver="GTiff",
        width=4,
        height=1,
        count=1,
        dtype="int16",
        crs="EPSG:32648",
        transform=from_origin(500000, 30, 30, 30),
        nodata=-9999,
    ) as dst:
        dst.write(np.array([[100, 105, -9999, 110]], dtype=np.int16), 1)

    tile = DemTile("fixture", str(raster), 1, (104.99, 0, 105.01, 0.1), "0" * 64)
    with RasterSampler((tile,), "EPSG:32648") as sampler:
        metrics = sample_line(
            LineString([(500001, 15), (500119, 15)]), sampler, support_m=90, structure=None
        )
    assert metrics["dem_supported_length_m"] == 0
    assert metrics["dem_valid_sample_count"] == 2
    assert metrics["forward_uphill_grade_p95_pct"] is None
    assert json.loads(metrics["profile_samples_json"])[1][1] is None
    assert "dem_nodata" in metrics["quality_flags"]


def test_adjustment_uses_directional_grade_and_calibrated_surface():
    from flashflood_data.pipelines.silver_road_routing_profile.config import VehicleProfile
    from flashflood_data.pipelines.silver_road_routing_profile.speed import build_direction

    profile = VehicleProfile.model_validate(
        {
            "default_allowed_classes": ["primary"],
            "speed_kmh_by_class": {"primary": {"kmh": 40, "source": "fixture", "kind": "observed"}},
            "surface_adjustments": {"gravel": {"speed_factor": 0.8, "source": "surface_fixture"}},
            "uphill_adjustment": {
                "seconds_factor_per_grade_pct": 0.02,
                "minimum_coverage_fraction": 0.8,
                "source": "grade_fixture",
            },
        }
    )
    edge = {"length_m": 1600, "highway_class": "primary", "surface": "gravel"}
    terrain = {
        "dem_coverage_fraction": 1.0,
        "forward_uphill_grade_p95_pct": 10.0,
        "reverse_uphill_grade_p95_pct": 0.0,
        "mountain_fraction": 1.0,
    }

    forward = build_direction(edge, {}, terrain, profile, "forward")
    reverse = build_direction(edge, {}, terrain, profile, "reverse")
    assert forward["base_travel_time_s"] == reverse["base_travel_time_s"] == 144
    assert forward["adjusted_travel_time_s"] == pytest.approx(216)
    assert reverse["adjusted_travel_time_s"] == pytest.approx(180)
    assert forward["adjustment_sources"] == ["surface_fixture", "grade_fixture"]


def test_assumed_uphill_is_capped_and_smoothness_applies_in_both_directions():
    from flashflood_data.pipelines.silver_road_routing_profile.config import (
        CONFIG_PATH,
        load_config,
    )
    from flashflood_data.pipelines.silver_road_routing_profile.speed import build_direction
    car = load_config(CONFIG_PATH).vehicle_profiles["car"]
    terrain = {"dem_coverage_fraction": 0.9, "forward_uphill_grade_p95_pct": 150,
               "reverse_uphill_grade_p95_pct": 0}
    edge = {"length_m":1000, "highway_class":"primary"}
    def travel(side):
        return build_direction(edge, {"smoothness":"bad"}, terrain, car, side)["adjusted_travel_time_s"]
    assert travel("reverse") == pytest.approx(90 / 0.8)
    assert travel("forward") == pytest.approx(travel("reverse") * 1.30)
    terrain["dem_coverage_fraction"] = 0.79
    assert travel("forward") == travel("reverse")
