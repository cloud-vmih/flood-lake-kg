from datetime import UTC, datetime

from flashflood_data.pipelines.gold_impact.exposure import build_basin_impacts


def test_exposure_deduplicates_kg_objects_and_preserves_downstream_uncertainty():
    assessments = [
        {"basin_id": "A", "assessment_id": "a", "priority_level": "MONITOR", "data_status": "OK"}
    ]
    path = [{"edge_id": "kg-a", "predicate": "LOCATED_IN"}]
    facility = {
        "basin_id": "A",
        "source_basin_id": "A",
        "entity": {"node_type": "FacilityNode", "facility_id": "f"},
        "path": path,
    }
    output = build_basin_impacts(
        release_id="r",
        target_time=datetime(2026, 7, 27, tzinfo=UTC),
        basin_version="v",
        basin_ids=["A", "B", "C"],
        assessments=assessments,
        related=[facility, facility],
        downstream=[
            {
                **facility,
                "basin_id": "B",
                "path": [
                    {"edge_id": "flow", "predicate": "FLOWS_TO"},
                    *path,
                ],
            }
        ],
        population=[{"basin_id": "A", "population_count": 50, "coverage_fraction": 0.9}],
        graph_version="g",
        input_snapshots={"silver.dim_facility": 4, "silver.population_by_basin": 5},
        method_version="test",
    )
    assert [row["impact_status"] for row in output] == [
        "POTENTIAL_EXPOSURE",
        "REVIEW_DOWNSTREAM",
        "UNKNOWN",
    ]
    assert output[0]["facility_count"] == 1 and output[0]["population_estimate"] == 50
    assert output[1]["population_estimate"] is None and output[1]["assessment_id"] is None
