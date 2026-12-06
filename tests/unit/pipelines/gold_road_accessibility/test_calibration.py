from datetime import UTC, datetime

from flashflood_data.pipelines.silver_road_routing_profile.calibration import calibrate


def test_does_not_weight_repeated_passes_as_new_edges_or_test_on_training_edges():
    common = {"highway_class": "primary", "distance_m": 1000}
    rows = [
        {**common, "road_edge_id": edge, "duration_s": seconds, "observed_at": f"2025-01-{day}T00:00:00Z"}
        for edge, seconds, day in (("a", 90, "01"), ("a", 90, "01"), ("b", 180, "01"),
                                   ("a", 90, "22"), ("c", 100, "22"))
    ]
    result = calibrate(rows, cutoff=datetime(2025, 1, 20, tzinfo=UTC), minimum_edges=2, source="fixture")
    assert result["speed_kmh_by_class"]["primary"]["kmh"] == 30
    assert result["training_edge_count_by_class"] == {"primary": 2}
    assert result["heldout_errors_by_class"] == {"primary": {"samples": 1, "mae_s": 20}}
    assert result["excluded_holdout_samples_with_training_edges"] == 1
