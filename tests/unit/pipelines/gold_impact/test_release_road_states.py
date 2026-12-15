from datetime import UTC, datetime

import httpx
import pytest


def test_trino_reader_pins_snapshot_and_drains_all_result_pages():
    from flashflood_data.serving.routing.trino import read_road_exceptions

    requests = []

    def trino(request):
        requests.append(request)
        if request.method == "POST":
            sql = request.content.decode()
            assert "lakehouse.gold.road_segment_impact FOR VERSION AS OF 42" in sql
            assert "release_id = 'risk-release-test'" in sql
            assert "road_version = 'v1'" in sql
            assert "vehicle_profile_id = 'car'" in sql
            assert "2026-07-27T07:00:00+00:00" in sql
            return httpx.Response(200, json={"nextUri": "http://trino:8080/v1/statement/1"})
        return httpx.Response(200, json={"data": [
            ["bridge", "forward", "CONFIRMED_CLOSED", [], [], ["A"], ["closure-a"], "[]"],
            ["bridge", "reverse", None, ["UNKNOWN"], ["COVERAGE_MISSING"], [], [], None],
        ]})

    with httpx.Client(base_url="http://trino:8080", transport=httpx.MockTransport(trino)) as client:
        rows = list(read_road_exceptions(
            client, 42, "risk-release-test", "v1", datetime(2026, 7, 27, 7, tzinfo=UTC), "car",
        ))
    assert [(row["direction"], row["field_status"]) for row in rows] == [
        ("forward", "CONFIRMED_CLOSED"), ("reverse", None),
    ]
    assert [request.method for request in requests] == ["POST", "GET"]


def test_trino_reader_fails_if_result_is_incomplete():
    from flashflood_data.serving.routing.trino import read_road_exceptions

    with httpx.Client(base_url="http://trino:8080", transport=httpx.MockTransport(
        lambda request: httpx.Response(200, json={"error": {"message": "snapshot expired"}}),
    )) as client, pytest.raises(RuntimeError, match="Trino"):
        list(read_road_exceptions(client, 42, "release", "v1", datetime.now(UTC), "car"))


def test_dense_and_sparse_states_agree_for_every_direction_at_release_scale():
    from flashflood_data.serving.routing.release import RoadStates

    count = 401_685
    graph = tuple((f"edge-{i // 2:06d}", "forward" if i % 2 == 0 else "reverse") for i in range(count))
    closure, risk, unknown = graph[0], graph[count // 2], graph[-1]
    sparse = [
        {"road_edge_id": closure[0], "direction": closure[1], "hazard_flags": ["AVOID_BY_POLICY"],
         "field_status": "CONFIRMED_CLOSED"},
        {"road_edge_id": risk[0], "direction": risk[1], "hazard_flags": ["AVOID_BY_POLICY"]},
    ]
    covered = set(graph) - {unknown}
    states = RoadStates.reconstruct(graph, covered, sparse, {
        "graph_arc_count": count, "covered_arc_count": count - 1,
        "unknown_arc_count": 1, "exception_row_count": 2,
    })
    exceptional = {
        closure: "EXCLUDED_CONFIRMED_CLOSURE", risk: "EXCLUDED_RISK", unknown: "EXCLUDED_UNKNOWN",
    }
    checked = 0
    for offset in range(0, count, 5000):
        for row in states.page(offset, 5000):
            key = row["road_edge_id"], row["direction"]
            assert key == graph[checked]
            assert row["routing_status"] == exceptional.get(key, "ELIGIBLE")
            checked += 1
    assert checked == count
