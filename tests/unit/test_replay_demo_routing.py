from pathlib import Path
from runpy import run_path

import pytest

RoadRouter = run_path(str(Path(__file__).parents[2] / "tools/replay_demo/routing.py"))["RoadRouter"]


def road(edge_id, source, target, length_m, basin_ids=(), direction="both", geometry=None):
    return {
        "id": edge_id,
        "source": source,
        "target": target,
        "length_m": length_m,
        "basin_ids": list(basin_ids),
        "direction": direction,
        "geometry": geometry or {"type": "LineString", "coordinates": [[0, 0], [1, 0]]},
    }


def test_risk_aware_route_takes_a_longer_detour_to_reduce_exposure():
    router = RoadRouter(
        [
            road("short", "A", "C", 100, ["wet", "monitored"]),
            road("detour-1", "A", "B", 60, ["unflagged"]),
            road("detour-2", "B", "C", 70, ["unflagged"]),
        ]
    )
    levels = {"wet": "PRIORITY_REVIEW", "monitored": "MONITOR", "unflagged": "NOT_FLAGGED"}

    result = router.compare("A", "C", levels)

    assert result["status"] == "OK"
    assert result["baseline"] == {
        "edge_ids": ["short"],
        "length_m": 100,
        "exposed_length_m": 100,
        "unknown_length_m": 0,
        "cost": 100,
        "geometry": {"type": "MultiLineString", "coordinates": [[[0, 0], [1, 0]]]},
    }
    assert result["risk_aware"]["edge_ids"] == ["detour-1", "detour-2"]
    assert result["risk_aware"]["length_m"] == 130
    assert result["risk_aware"]["exposed_length_m"] == 0
    assert result["risk_aware"]["cost"] == 130


def test_overlapping_basins_use_maximum_penalty_and_preserve_unknown_coverage():
    router = RoadRouter([road("shared", "A", "B", 100, ["monitored", "wet", "missing"])])

    result = router.compare("A", "B", {"monitored": "MONITOR", "wet": "PRIORITY_REVIEW"})

    assert result["risk_aware"]["cost"] == 500
    assert result["risk_aware"]["exposed_length_m"] == 100
    assert result["risk_aware"]["unknown_length_m"] == 100


@pytest.mark.parametrize("basin_ids", [[], ["unavailable"], ["partial"], ["missing"]])
def test_unknown_road_exposure_carries_its_own_penalty(basin_ids):
    router = RoadRouter([road("uncertain", "A", "B", 100, basin_ids)])

    result = router.compare(
        "A", "B", {"unflagged": "NOT_FLAGGED", "unavailable": None, "partial": "PARTIAL"}
    )

    assert result["risk_aware"]["cost"] == 400
    assert result["risk_aware"]["exposed_length_m"] == 0
    assert result["risk_aware"]["unknown_length_m"] == 100


def test_zero_lambda_returns_identical_routes_and_ties_ignore_input_order():
    edges = [
        road("shared-2", "A", "B", 60, ["wet"]),
        road("shared-1", "A", "B", 60, ["wet"]),
        road("next", "B", "C", 70, ["wet"]),
    ]
    levels = {"wet": "PRIORITY_REVIEW"}

    result = RoadRouter(edges).compare("A", "C", levels, risk_lambda=0)

    assert result == RoadRouter(list(reversed(edges))).compare("A", "C", levels, risk_lambda=0)
    assert result["baseline"] == result["risk_aware"]
    assert result["baseline"]["edge_ids"] == ["shared-1", "next"]


def test_one_way_edges_and_disconnected_components_return_no_route():
    router = RoadRouter(
        [
            road("one-way", "A", "B", 50, direction="forward"),
            road("reverse-only", "C", "B", 50, direction="reverse"),
            road("separate", "D", "E", 50),
        ]
    )
    levels = {"dry": "NOT_FLAGGED"}
    expected = {"status": "NO_ROUTE", "baseline": None, "risk_aware": None}

    assert router.compare("A", "C", levels)["baseline"]["edge_ids"] == ["one-way", "reverse-only"]
    assert router.compare("C", "A", levels) == expected
    assert router.compare("A", "E", levels) == expected
    assert router.compare("A", "invalid", levels) == expected


def test_geometry_follows_edge_traversal_order_and_reverses_multiline_parts():
    router = RoadRouter(
        [
            road(
                "first-in-source-order",
                "A",
                "B",
                100,
                geometry={"type": "LineString", "coordinates": [[0, 0], [1, 0]]},
            ),
            road(
                "second-in-source-order",
                "B",
                "C",
                200,
                geometry={
                    "type": "MultiLineString",
                    "coordinates": [[[1, 0], [2, 0]], [[2, 0], [3, 0]]],
                },
            ),
        ]
    )

    result = router.compare("C", "A", {"dry": "NOT_FLAGGED"})

    assert result["baseline"]["edge_ids"] == ["second-in-source-order", "first-in-source-order"]
    assert result["baseline"]["geometry"] == {
        "type": "MultiLineString",
        "coordinates": [[[3, 0], [2, 0]], [[2, 0], [1, 0]], [[1, 0], [0, 0]]],
    }


def test_missing_snapshot_or_assessment_returns_no_data():
    expected = {"status": "NO_DATA", "baseline": None, "risk_aware": None}

    assert RoadRouter([]).compare("A", "B", {"dry": "NOT_FLAGGED"}) == expected
    assert (
        RoadRouter([road("only", "A", "B", 50, ["x"])]).compare("A", "B", {"x": "NO_DATA"})
        == expected
    )


def test_default_pair_is_reachable_within_largest_component_and_stable():
    edges = [
        road("separate", "X", "Y", 5),
        road("main-1", "B", "A", 20, direction="forward"),
        road("main-2", "C", "B", 30, direction="forward"),
    ]
    router = RoadRouter(edges)

    assert router.nodes == ("A", "B", "C", "X", "Y")
    assert router.default_pair == ("C", "A")
    assert RoadRouter(list(reversed(edges))).default_pair == router.default_pair
    assert router.compare(*router.default_pair, {"dry": "NOT_FLAGGED"})["status"] == "OK"
    assert RoadRouter([]).default_pair is None


@pytest.mark.parametrize("risk_lambda", [-1, float("nan"), float("inf")])
def test_risk_lambda_must_be_finite_and_nonnegative(risk_lambda):
    with pytest.raises(ValueError, match="risk_lambda"):
        RoadRouter([]).compare("A", "B", {}, risk_lambda=risk_lambda)


def test_unrepresentable_route_cost_raises_an_error_for_the_caller():
    router = RoadRouter([road("only", "A", "B", 100, ["wet"])])

    with pytest.raises(ValueError, match="route cost"):
        router.compare("A", "B", {"wet": "PRIORITY_REVIEW"}, risk_lambda=1e308)
