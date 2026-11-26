"""Topology matching uses shared nodes and physical, unconditioned elevations."""

from dataclasses import FrozenInstanceError
from types import SimpleNamespace

import numpy as np
import pytest
from affine import Affine

from flashflood_data.pipelines.silver_river.hydraulics import (
    HydraulicPolicy,
    derive_hydraulics,
    match_nodes,
    trace_reaches,
)


def grid(raw=None):
    raw = np.tile(np.arange(7, 0, -1, dtype=float), (7, 1)) if raw is None else raw
    direction = np.ones((7, 7), dtype=np.int16)
    direction[1, 1] = 2
    direction[3, 1] = 128
    return SimpleNamespace(
        original_dem=raw,
        conditioned_dem=raw.copy(),
        flow_direction=direction,
        flow_accumulation=np.ones((7, 7)) * 100,
        valid_mask=np.ones((7, 7), dtype=bool),
        transform=Affine(10, 0, 0, 0, -10, 70),
        crs="EPSG:32648",
        manifest={"artifact_id": "toy", "domain_complete": True},
    )


def policy(**kwargs):
    return HydraulicPolicy(
        source_crs="EPSG:32648",
        search_radius_m=1,
        min_contributing_area_km2=0,
        max_corridor_deviation_m=20,
        **kwargs,
    )


def xy(row, col):
    return (col * 10 + 5, 65 - row * 10)


def reach(name, up, down, cells):
    return {
        "river_reach_id": name,
        "upstream_node_id": up,
        "downstream_node_id": down,
        "coordinates": [xy(*c) for c in cells],
        "length_km": 999,
    }


def y_reaches():
    return [
        reach("a", "a", "j", [(1, 1), (2, 2)]),
        reach("b", "b", "j", [(3, 1), (2, 2)]),
        reach("c", "j", "c", [(2, 2), (2, 5)]),
    ]


def test_y_junction_shared_node_and_metric_length_preserve_identity():
    reaches = y_reaches()
    result = derive_hydraulics(reaches, grid(), policy())
    assert len(result["nodes"]) == 4
    junction = next(n for n in result["nodes"] if n["node_id"] == "j")
    assert junction["cell"] == (2, 2)
    diagnostics = {r["river_reach_id"]: r for r in result["reaches"]}
    assert diagnostics["c"]["dem_path_length_m"] == 30
    assert diagnostics["c"]["channel_slope_m_m"] == pytest.approx(3 / 30)
    assert all(r["hydraulic_quality_status"] == "passed" for r in result["reaches"])
    assert reaches[2]["length_km"] == 999
    reversed_result = derive_hydraulics(list(reversed(reaches)), grid(), policy())
    assert reversed_result == result


@pytest.mark.parametrize(
    "field,value",
    [
        ("search_radius_m", float("nan")),
        ("min_contributing_area_km2", -1),
        ("max_candidates_per_node", 0),
        ("source_crs", "invalid"),
        ("algorithm_version", ""),
    ],
)
def test_policy_rejects_invalid(field, value):
    with pytest.raises(ValueError):
        HydraulicPolicy(**{field: value})


def test_policy_is_frozen():
    p = policy()
    with pytest.raises(FrozenInstanceError):
        p.search_radius_m = 3


def test_raw_negative_drop_never_uses_conditioned_drop():
    g = grid()
    g.original_dem[2, 5] = 100
    result = derive_hydraulics([y_reaches()[2]], g, policy(max_conditioning_delta_m=200))
    r = result["reaches"][0]
    assert r["elevation_drop_m"] is None
    assert r["channel_slope_m_m"] is None
    assert r["hydraulic_reason_code"] == "negative_physical_drop"
    assert r["raw_elevation_drop_m"] < 0
    assert r["routing_elevation_drop_m"] > 0


def test_flat_profile_keeps_real_zero_and_warning():
    r = derive_hydraulics([y_reaches()[2]], grid(np.ones((7, 7))), policy())["reaches"][0]
    assert r["channel_slope_m_m"] == 0
    assert r["hydraulic_reason_code"] == "flat_or_waterbody"


@pytest.mark.parametrize(
    "kind,expected",
    [
        ("nodata", "nodata"),
        ("boundary", "boundary_hit"),
        ("loop", "path_loop"),
        ("wrong", "wrong_branch"),
    ],
)
def test_fail_closed_paths(kind, expected):
    g = grid()
    if kind == "nodata":
        g.valid_mask[2, 3] = False
    elif kind == "boundary":
        g.manifest["domain_complete"] = False
    elif kind == "loop":
        g.flow_direction[2, 3] = 16
    else:
        g.flow_direction[2, 3] = 0
    r = derive_hydraulics([y_reaches()[2]], g, policy())["reaches"][0]
    assert r["channel_slope_m_m"] is None
    assert r["hydraulic_reason_code"] == expected


def test_candidate_budget_never_claims_uniqueness():
    p = HydraulicPolicy(
        source_crs="EPSG:32648",
        search_radius_m=40,
        min_contributing_area_km2=0,
        max_candidates_per_node=2,
    )
    nodes = derive_hydraulics([y_reaches()[2]], grid(), p)["nodes"]
    assert all(n["reason_code"] == "candidate_budget_exceeded" for n in nodes)


def test_inconsistent_node_coordinates_fatal():
    reaches = y_reaches()
    reaches[2]["coordinates"][0] = xy(2, 3)
    with pytest.raises(ValueError, match="inconsistent node"):
        derive_hydraulics(reaches, grid(), policy())


def test_distinct_node_collapse_never_produces_slope():
    r = reach("x", "u", "d", [(2, 2), (2, 2)])
    diagnostic = derive_hydraulics([r], grid(), policy())["reaches"][0]
    assert diagnostic["hydraulic_reason_code"] == "node_collapse"
    assert diagnostic["channel_slope_m_m"] is None


def test_trace_reaches_accepts_explicit_shared_diagnostics():
    reaches = y_reaches()
    nodes = [
        {"node_id": "a", "coordinates": xy(1, 1)},
        {"node_id": "b", "coordinates": xy(3, 1)},
        {"node_id": "j", "coordinates": xy(2, 2)},
        {"node_id": "c", "coordinates": xy(2, 5)},
    ]
    matched = match_nodes(nodes, reaches, grid(), policy())
    assert trace_reaches(reaches, matched, grid(), policy())[2]["river_reach_id"] == "c"


def test_parallel_larger_channel_does_not_attract_snap():
    g = grid()
    g.flow_accumulation[3, :] = 10_000_000
    r = reach("parallel", "up", "down", [(2, 1), (2, 5)])
    p = HydraulicPolicy(
        source_crs="EPSG:32648",
        search_radius_m=11,
        min_contributing_area_km2=0,
        max_corridor_deviation_m=2,
        ambiguity_margin=0,
    )
    result = derive_hydraulics([r], g, p)
    assert [n["cell"][0] for n in result["nodes"]] == [2, 2]
    assert result["reaches"][0]["hydraulic_quality_status"] == "passed"


def test_equal_parallel_channels_are_ambiguous_not_order_dependent():
    g = grid()
    r = {
        "river_reach_id": "parallel",
        "upstream_node_id": "up",
        "downstream_node_id": "down",
        "coordinates": [(15, 40), (55, 40)],
    }
    p = HydraulicPolicy(
        source_crs="EPSG:32648",
        search_radius_m=6,
        min_contributing_area_km2=0,
        max_corridor_deviation_m=6,
    )
    result = derive_hydraulics([r], g, p)
    assert all(n["reason_code"] == "ambiguous_snap" for n in result["nodes"])
    assert result["reaches"][0]["channel_slope_m_m"] is None


def test_multipart_connected_geometry_is_supported_without_mutation():
    from shapely.geometry import MultiLineString

    r = reach("multipart", "u", "d", [(2, 2), (2, 5)])
    r.pop("coordinates")
    geometry = MultiLineString([[xy(2, 2), xy(2, 3)], [xy(2, 3), xy(2, 5)]])
    r["geometry_wkb"] = geometry.wkb
    result = derive_hydraulics([r], grid(), policy())
    assert result["reaches"][0]["dem_path_length_m"] == 30
    assert r["geometry_wkb"] == geometry.wkb


def test_assignment_and_trace_budget_fail_closed():
    for p, reason in (
        (policy(max_assignment_states=1), "assignment_budget_exceeded"),
        (policy(max_trace_steps=1), "trace_budget_exceeded"),
    ):
        r = derive_hydraulics([y_reaches()[2]], grid(), p)["reaches"][0]
        assert r["hydraulic_reason_code"] == reason
        assert r["channel_slope_m_m"] is None


def test_excessive_conditioning_and_original_profile_anomaly():
    g = grid()
    g.conditioned_dem[2, 3] += 20
    r = derive_hydraulics([y_reaches()[2]], g, policy())["reaches"][0]
    assert r["hydraulic_reason_code"] == "excessive_conditioning"
    g = grid()
    g.original_dem[2, 3] += 8
    g.conditioned_dem = g.original_dem.copy()
    r = derive_hydraulics([y_reaches()[2]], g, policy())["reaches"][0]
    assert r["hydraulic_reason_code"] == "original_profile_anomaly"


def test_outside_coverage_does_not_snap_inward():
    r = reach("outside", "up", "down", [(2, -1), (2, 5)])
    result = derive_hydraulics([r], grid(), policy())
    assert result["reaches"][0]["hydraulic_reason_code"] == "outside_coverage"


def test_candidate_grid_scan_budget_and_trace_work_budget():
    p = policy(max_candidate_cells=1)
    assert (
        derive_hydraulics([y_reaches()[2]], grid(), p)["nodes"][0]["reason_code"]
        == "candidate_budget_exceeded"
    )
    p = policy(max_total_trace_cells=1)
    assert (
        derive_hydraulics([y_reaches()[2]], grid(), p)["reaches"][0]["hydraulic_reason_code"]
        == "trace_budget_exceeded"
    )


def test_invalid_topology_and_duplicate_reach_are_fatal():
    r = y_reaches()[2]
    with pytest.raises(ValueError, match="duplicate"):
        derive_hydraulics([r, r], grid(), policy())
    reverse = reach("reverse", "c", "j", [(2, 5), (2, 2)])
    with pytest.raises(ValueError, match="cycle"):
        derive_hydraulics([r, reverse], grid(), policy())


def test_external_diagnostics_cannot_route_through_other_node():
    r = y_reaches()[2]
    nodes = [
        {"node_id": "j", "cell": (2, 2)},
        {"node_id": "c", "cell": (2, 5)},
        {"node_id": "other", "cell": (2, 3)},
    ]
    diagnostic = trace_reaches([r], nodes, grid(), policy())[0]
    assert diagnostic["hydraulic_reason_code"] == "wrong_branch"
    assert diagnostic["channel_slope_m_m"] is None


def test_trace_adjacent_to_nodata_domain_cut_is_not_proven():
    g = grid()
    g.valid_mask[1, 3] = False
    r = derive_hydraulics([y_reaches()[2]], g, policy())["reaches"][0]
    assert r["hydraulic_reason_code"] == "boundary_hit"
    assert r["channel_slope_m_m"] is None


def test_kernel_manifest_complete_domain_contract():
    g = grid()
    g.manifest = {
        "artifact_id": "toy",
        "accumulation_scope": "complete_domain",
        "policy": {"vertical_unit": "m"},
    }
    assert (
        derive_hydraulics([y_reaches()[2]], g, policy())["reaches"][0]["hydraulic_quality_status"]
        == "passed"
    )
    g.manifest["policy"]["vertical_unit"] = "ft"
    with pytest.raises(ValueError, match="vertical unit"):
        derive_hydraulics([y_reaches()[2]], g, policy())


def test_junction_cannot_be_snapped_downstream_of_first_confluence():
    reaches = [reach("a", "a", "j", [(1, 1), (2, 3)]), reach("b", "b", "j", [(3, 1), (2, 3)])]
    r = derive_hydraulics(reaches, grid(), policy())["reaches"]
    assert all(d["hydraulic_reason_code"] == "wrong_branch" for d in r)
    assert all(d["channel_slope_m_m"] is None for d in r)


def test_explicit_nodes_must_agree_with_source_topology_coordinates():
    nodes = [{"node_id": "j", "coordinates": xy(2, 3)}, {"node_id": "c", "coordinates": xy(2, 5)}]
    with pytest.raises(ValueError, match="inconsistent node"):
        match_nodes(nodes, [y_reaches()[2]], grid(), policy())


def test_explicit_local_domain_pilot_metrics_warn_but_boundary_still_null():
    g = grid()
    g.manifest["domain_complete"] = False
    p = policy(allow_local_domain_metrics=True)
    r = derive_hydraulics([y_reaches()[2]], g, p)["reaches"][0]
    assert r["hydraulic_quality_status"] == "warning"
    assert r["hydraulic_reason_code"] == "boundary_limited_accumulation"
    assert r["channel_slope_m_m"] == pytest.approx(0.1)
    r = reach("boundary", "u", "d", [(0, 2), (0, 5)])
    d = derive_hydraulics([r], g, p)["reaches"][0]
    assert d["hydraulic_reason_code"] == "boundary_hit"
    assert d["channel_slope_m_m"] is None


def test_trace_external_nodes_also_rejects_hidden_early_confluence():
    reaches = [reach("a", "a", "j", [(1, 1), (2, 3)]), reach("b", "b", "j", [(3, 1), (2, 3)])]
    nodes = [
        {"node_id": "a", "cell": (1, 1)},
        {"node_id": "b", "cell": (3, 1)},
        {"node_id": "j", "cell": (2, 3)},
    ]
    diagnostics = trace_reaches(reaches, nodes, grid(), policy())
    assert all(d["hydraulic_reason_code"] == "wrong_branch" for d in diagnostics)
    assert all(d["channel_slope_m_m"] is None for d in diagnostics)


def test_short_d8_path_is_rejected_by_matcher_and_explicit_trace():
    r = reach("detour", "u", "d", [(2, 2), (0, 2), (0, 3), (2, 3)])
    p = policy(min_path_length_ratio=0.5, max_path_length_ratio=2.0)
    matched = derive_hydraulics([r], grid(), p)["reaches"][0]
    traced = trace_reaches(
        [r],
        [{"node_id": "u", "cell": (2, 2)}, {"node_id": "d", "cell": (2, 3)}],
        grid(),
        p,
    )[0]
    for diagnostic in (matched, traced):
        assert diagnostic["hydraulic_reason_code"] == "path_length_out_of_range"
        assert diagnostic["channel_slope_m_m"] is None
    assert traced["path_length_ratio"] == pytest.approx(0.2)


def test_split_confluence_can_keep_a_verified_outgoing_reach():
    reaches = [
        reach("a", "a", "j", [(1, 1), (2, 3)]),
        reach("b", "b", "j", [(3, 1), (2, 3)]),
        reach("out", "j", "d", [(2, 3), (2, 5)]),
    ]
    result = derive_hydraulics(reaches, grid(), policy(max_shared_confluence_length_m=10))
    rows = {r["river_reach_id"]: r for r in result["reaches"]}
    for name in ("a", "b"):
        assert rows[name]["hydraulic_reason_code"] == "split_confluence"
        assert rows[name]["channel_slope_m_m"] is None
    assert rows["out"]["channel_slope_m_m"] == pytest.approx(0.1)

    strict = derive_hydraulics(reaches, grid(), policy(max_shared_confluence_length_m=9))
    assert all(r["channel_slope_m_m"] is None for r in strict["reaches"])
