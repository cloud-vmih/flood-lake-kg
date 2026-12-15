import json
from datetime import UTC, datetime, timedelta

from tools.calibration.gfs_runoff_reference import archive_ready, compare


def test_archive_simulation_requires_the_full_cycle_release_evidence():
    cycle = datetime(2025, 7, 1, tzinfo=UTC)
    row = {
        "model_run_time": cycle.isoformat(),
        "selection_json": json.dumps({
            "source_revision": 5, "source_grid_version": "grid-v1", "options": {"forecast_hours": 2},
        }),
    }

    def projection(indexes):
        return archive_ready(
            [{**row, "provider_metadata_json": json.dumps({"archive_index_last_modified_by_lead": indexes})}],
            lead_count=2, delay=timedelta(hours=4, minutes=20),
        )

    indexes = {"1": "Tue, 01 Jul 2025 04:00:00 GMT", "2": "Tue, 01 Jul 2025 04:30:00 GMT"}
    assert projection(indexes) == {(cycle, 5, "grid-v1"): cycle + timedelta(hours=4, minutes=30)}
    assert projection({**indexes, "2": None}) == {}


def test_runoff_threshold_requires_coverage_in_each_fit_season_and_a_holdout():
    key = ("100", "grid-v1")
    # Many hours tied at the tail, spread across ten independently catalogued events.
    train = {key: [(float(value >= 90), f"{year}-{value % 10}", year)
                   for year in (2022, 2023) for value in range(100) for _ in range(2)]}
    scan = {"expected_hours_per_basin": 400, "expected_hours_by_year": {2022: 200, 2023: 200}}
    test = {key: [(1.0, "held-out-storm", 2025)] * 24}
    holdout = {"expected_hours_per_basin": 24}
    assert compare(train, scan, test, holdout)[0]["p95_candidate_mm"] == 1.0
    assert compare(train, scan, {}, None)[0]["p95_candidate_mm"] is None

    uneven = {**scan, "expected_hours_per_basin": 470, "expected_hours_by_year": {2022: 200, 2023: 270}}
    assert compare(train, uneven, test, holdout)[0]["p95_candidate_mm"] is None
