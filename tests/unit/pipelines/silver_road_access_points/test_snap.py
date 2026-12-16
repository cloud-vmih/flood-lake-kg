import pytest
from shapely.geometry import LineString, Point

from flashflood_data.pipelines.silver_road_access_points import snap


def test_two_points_keep_separate_positions_on_an_oriented_oneway_edge():
    index = snap.SnapIndex([snap.RoadCandidate("oneway", LineString([(100, 0), (0, 0)]))])

    assert index.snap(Point(75, 2)).edge_fraction == pytest.approx(0.25)
    assert index.snap(Point(20, 3)).edge_fraction == pytest.approx(0.8)


def test_access_point_uses_known_entrance_instead_of_nearest_grade_separated_edge():
    index = snap.SnapIndex([
        snap.RoadCandidate("bridge", LineString([(0, 0), (100, 0)]), is_grade_separated=True),
        snap.RoadCandidate("ground", LineString([(0, 20), (100, 20)])),
        snap.RoadCandidate("prohibited", LineString([(0, 25), (100, 25)]), eligible=False),
    ])

    result = index.snap(Point(50, 1), entrance=Point(50, 24))

    assert result.road_edge_id == "ground"
    assert result.snap_distance_m == pytest.approx(4)


def test_near_tie_and_unsurveyed_gateway_do_not_create_connections():
    index = snap.SnapIndex([
        snap.RoadCandidate("one", LineString([(0, 0), (100, 0)])),
        snap.RoadCandidate("two", LineString([(0, 2), (100, 2)])),
    ], max_distance_m=20, ambiguity_m=3)

    assert index.snap(Point(50, 1)).snap_status == "ambiguous"
    assert index.snap(Point(50, 100)).snap_status == "too_far"
    result = index.snap(Point(50, 0), road_edge_id="one", surveyed=False)
    assert result.snap_status == "unverified_gateway"
    assert result.road_edge_id is None
    anchored = index.snap(Point(100, 0), road_edge_id="one", surveyed=False, anchor_fraction=1)
    assert (anchored.snap_status, anchored.road_edge_id, anchored.edge_fraction) == (
        "unverified_gateway", "one", 1,
    )


def test_controlled_highway_requires_an_explicit_entry_edge():
    highway = snap.RoadCandidate(
        "through-highway", LineString([(0, 0), (100, 0)]), requires_explicit_entry=True,
    )
    index = snap.SnapIndex([highway])

    assert index.snap(Point(10, 1)).snap_status == "insufficient_access_evidence"
    assert index.snap(Point(10, 1), road_edge_id="through-highway").snap_status == "snapped"


def test_only_resolve_tie_at_same_graph_node():
    first = snap.RoadCandidate("a", LineString([(0,0),(10,0)]), end_node="joint")
    point = Point(11, -1)
    for node, expected in (("joint", "snapped"), ("other", "ambiguous"), (None, "ambiguous")):
        second = snap.RoadCandidate("b", LineString([(10,0),(10,10)]), start_node=node)
        result = snap.SnapIndex([first, second]).snap(point)
        assert result.snap_status == expected
        if expected == "snapped":
            assert result.road_edge_id == "a" and result.edge_fraction == 1
    assert snap.SnapIndex([first, second]).snap(Point(9, 1)).snap_status == "ambiguous"
