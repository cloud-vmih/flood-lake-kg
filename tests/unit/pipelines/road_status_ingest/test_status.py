from datetime import UTC, datetime

import pytest
from shapely.geometry import LineString, Point

from flashflood_data.pipelines.road_status_ingest import match, parser, quality, source

CSV = b"report_id,road_ref,status,direction,valid_from,valid_to\n42,R1,CLOSED,forward,2026-12-03T00:00:00Z,2026-12-03T02:00:00Z\n"


def _time(hour):
    return datetime(2026, 12, 3, hour, tzinfo=UTC)


def _report(payload=CSV, *, available_at=None, file_format="csv"):
    batch = source.FileBatch.from_bytes("provincial-notice", file_format, payload, available_at or _time(1))
    raw, = parser.parse_batch(batch)
    return quality.validate(raw, vehicle_profile_ids={"motorcar"})


def test_repeat_ingest_keeps_source_identity_and_uses_half_open_intervals():
    first = _report()
    second = _report(available_at=_time(2))
    assert first.evidence_id == second.evidence_id
    assert not quality.is_effective(first, as_of_time=_time(0), target_time=_time(0))
    assert quality.is_effective(
        first, as_of_time=_time(0), target_time=_time(0), retrospective=True,
    )
    assert quality.is_effective(first, as_of_time=_time(1), target_time=_time(1))
    assert not quality.is_effective(first, as_of_time=_time(2), target_time=_time(2))


def test_ambiguous_reference_is_review_only_and_geometry_can_disambiguate():
    index = match.MatchIndex("graph-a", [
        match.MatchEdge("first", LineString([(0, 0), (80, 0)]), ("R1",)),
        match.MatchEdge("second", LineString([(0, 15), (80, 15)]), ("R1",)),
    ])
    report = _report()
    unresolved = index.match(report)
    assert (unresolved.review_status, unresolved.road_edge_id) == ("needs_review", None)
    resolved = index.match(report, geometry=Point(20, 14))
    assert (resolved.road_edge_id, resolved.road_version, report.direction) == (
        "second", "graph-a", "forward",
    )


def test_later_open_report_only_supersedes_forward_closure_when_available():
    closed = _report()
    opened = _report(
        CSV.replace(b"42,R1,CLOSED", b"43,R1,OPEN").replace(b"T00:", b"T01:"),
        available_at=_time(2),
    )
    assert quality.latest_status(
        [closed, opened], as_of_time=_time(1), target_time=_time(1), direction="forward",
        vehicle_profile_id="motorcar",
    ) == "CLOSED"
    assert quality.latest_status(
        [closed, opened], as_of_time=_time(2), target_time=_time(1), direction="forward",
        vehicle_profile_id="motorcar",
    ) == "OPEN"
    assert quality.latest_status(
        [closed, opened], as_of_time=_time(2), target_time=_time(1), direction="reverse",
        vehicle_profile_id="motorcar",
    ) is None


def test_invalid_vehicle_or_unbounded_timestamp_is_rejected():
    with pytest.raises(ValueError, match="timezone"):
        _report(CSV.replace(b"00:00:00Z", b"00:00:00"))
    with pytest.raises(ValueError, match="vehicle_profile_id"):
        _report(CSV.replace(b"valid_to\n", b"valid_to,vehicle_profile_id\n").rstrip() + b",truck\n")



def test_direction_bound_to_an_older_graph_requires_review_on_rematch():
    index = match.MatchIndex("new-graph", [
        match.MatchEdge("new-edge", LineString([(80, 0), (0, 0)]), ("R1",)),
    ])
    closure = _report(CSV.replace(b"valid_to\n", b"valid_to,road_version\n").rstrip() + b",old-graph\n")

    result = index.match(closure)

    assert result.review_status == "needs_review"
    assert result.road_edge_id is None


def test_geojson_status_geometry_and_provider_reference_survive_parsing():
    payload = b'''
    {"type":"FeatureCollection","features":[{
      "type":"Feature","id":55,"geometry":{"type":"Point","coordinates":[104,21]},
      "properties":{"status":"RESTRICTED","valid_from":"2026-12-03T00:00:00Z"}
    }]}
    '''

    report = _report(payload, file_format="geojson")

    assert report.geometry.equals(Point(104, 21))
    assert report.source.record_id == "55"
