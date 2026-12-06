import pytest
from shapely import from_wkb
from shapely.geometry import LineString, MultiLineString

from flashflood_data.pipelines.silver_road import normalize
from flashflood_data.pipelines.silver_road.normalize import (
    _normalize_geometry,
    _parse_way_tags,
)
from flashflood_data.pipelines.silver_road.topology import _split_geometry


@pytest.mark.parametrize(
    ("tags", "expected"),
    [
        ({"oneway": "-1"}, (True, True)),
        ({"oneway": "no", "junction": "roundabout"}, (False, False)),
        ({"junction": "roundabout"}, (True, False)),
        ({"oneway": "reversible"}, (None, False)),
    ],
)
def test_oneway_tags(tags, expected):
    result = _parse_way_tags({"highway": "primary", **tags}, 18)
    assert (result.oneway, result.reverse) == expected


def test_grade_evidence_isolates_conflicts_and_keeps_ford():
    ground = _parse_way_tags({"highway": "primary"}, 18)
    bridge = _parse_way_tags({"highway": "primary", "bridge": "yes"}, 18)
    ford = _parse_way_tags({"highway": "track", "ford": "yes"}, 18)
    bad = {"highway": "trunk", "bridge": "yes", "tunnel": "yes"}
    assert ground.grade_key != bridge.grade_key
    assert ford.ford is True
    assert ford.grade_key == ground.grade_key
    assert _parse_way_tags(bad, 18).grade_key != _parse_way_tags(bad, 19).grade_key


def test_geometry_reversal_keeps_directed_multiline_order():
    first = [(104, 21), (104.5, 21), (105, 21)]
    second = [(105, 21), (105.5, 21)]
    value = MultiLineString([first, second]).wkb
    parts, error = _normalize_geometry(value, "EPSG:4326", True, 7)
    assert error is None
    assert [list(from_wkb(part).coords) for part in parts] == [
        list(reversed(second)),
        list(reversed(first)),
    ]


def test_closed_roundabout_splits_without_dropping_its_closing_edge():
    ring = LineString([(104, 21), (105, 21), (105, 22), (104, 21)])
    segments = _split_geometry(ring.wkb, [])
    assert len(segments) == 2
    assert segments[0][1] == segments[1][0]
    assert segments[1][1] == segments[0][0]


def test_distinct_sub_centimeter_vertices_stay_distinct():
    line = LineString([(104.00000001, 21), (104.00000002, 21)])
    parts, error = _normalize_geometry(line.wkb, "EPSG:4326", False, 7)
    assert error is None
    assert list(from_wkb(parts[0]).coords) == list(line.coords)


def test_reversed_way_keeps_references_aligned_through_coincident_vertices():
    coordinates = [(104, 21), (104, 21), (105, 21)]
    parts, refs, error = normalize._normalize_referenced_geometry(
        LineString(coordinates).wkb, "EPSG:4326", True, 7, [100, 200, 300]
    )
    assert error is None
    assert list(from_wkb(parts[0]).coords) == list(reversed(coordinates))
    assert refs == [300, 200, 100]


@pytest.mark.parametrize("refs", [None, [], [100], [100, 200, 300], [100, None], [0, 200]])
def test_referenced_way_rejects_invalid_or_misaligned_node_refs(refs):
    line = LineString([(104, 21), (105, 21)])
    parts, _, error = normalize._normalize_referenced_geometry(
        line.wkb, "EPSG:4326", False, 7, refs
    )
    assert parts == []
    assert error == "road_osm_node_refs_aligned"


def test_referenced_way_rejects_multipart_geometry():
    geometry = MultiLineString([[(104, 21), (105, 21)], [(105, 21), (106, 21)]])
    parts, _, error = normalize._normalize_referenced_geometry(
        geometry.wkb, "EPSG:4326", False, 7, [100, 200, 200, 300]
    )
    assert parts == []
    assert error == "road_osm_node_refs_aligned"


def test_coincident_endpoints_with_different_refs_do_not_split_the_way():
    ring = LineString([(104, 21), (105, 21), (105, 22), (104, 21)])
    segments = _split_geometry(ring.wkb, [], [100, 200, 300, 400])
    assert len(segments) == 1
    assert list(from_wkb(segments[0][2]).coords) == list(ring.coords)
    assert segments[0][4:] == (100, 400)


def test_coincident_referenced_junctions_keep_separate_positive_length_edges():
    vertices = [(104, 21), (105, 21), (105, 21), (106, 21)]
    segments = _split_geometry(LineString(vertices).wkb, [1, 2], [100, 200, 300, 400])
    assert [segment[4:] for segment in segments] == [(100, 200), (300, 400)]
    assert all(from_wkb(segment[2]).length > 0 for segment in segments)
