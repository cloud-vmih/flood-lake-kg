from types import SimpleNamespace

import pytest
from pydantic import ValidationError
from shapely import Point


def test_preview_graph_links_reads_only_the_pinned_graph(monkeypatch):
    from flashflood_data.serving.routing import preview
    from flashflood_data.shared.simulation_preview import PreviewQuery

    selector = {"action": "graph-links", "target_time": "2026-12-18T00:00:00Z",
                "node_kind": "RoadEdgeNode", "node_id": "road11"}
    with pytest.raises(ValidationError, match="requires a supported node"):
        PreviewQuery.model_validate({**selector, "node_id": None})

    frame = {"graph_version": "pinned-graph"}
    driver = object()
    runtime = SimpleNamespace(inputs=SimpleNamespace(repository=SimpleNamespace(driver=driver)))
    monkeypatch.setattr(preview, "preview_inputs", lambda *_:
                        ({"graph_version": frame["graph_version"], "road_version": "roads"}, {}, []))

    def links(db, scope, kind, key, offset):
        assert db is driver
        assert offset == 0
        assert (scope.graph_version, kind, key) == ("pinned-graph", "RoadEdgeNode", "road11")
        return {"rows": [], "graph_version": scope.graph_version}

    monkeypatch.setattr(preview, "graph_links", links)
    request = SimpleNamespace(query=PreviewQuery.model_validate(selector))
    assert preview.evaluate(None, runtime, request, frame, {}) == {
        "graph": {"rows": [], "graph_version": "pinned-graph"},
        "locations": {"type": "FeatureCollection", "features": []},
    }


def test_preview_facility_feature_uses_graph_version_even_with_superseded_geometry():
    from flashflood_data.serving.routing import preview

    records = [
        {
            "facility_id": "f",
            "facility_version": version,
            "name": version,
            "geometry_wkb": Point(i, 21).wkb,
            "crs": "EPSG:4326",
        }
        for i, version in enumerate(["v1", "v2"], 103)
    ]
    entity = {"node_type": "FacilityNode", "facility_id": "f", "business_version": "v1"}
    kg = SimpleNamespace(
        driver=None,
        related_entities=lambda *_: [{"path": [{"predicate": "LOCATED_IN"}], "entity": entity}],
    )
    runtime = SimpleNamespace(
        inputs=SimpleNamespace(repository=kg, read=lambda *_a, **_kw: records)
    )
    result = preview._explain(
        None,
        runtime,
        SimpleNamespace(mode="nearby", hops=1, basin_id="12"),
        {"impact_status": "POTENTIAL_EXPOSURE"},
        SimpleNamespace(graph_version="g"),
        {},
        {"silver.dim_facility": 1},
        None,
    )
    assert result["facilities"] == [{"id": "f", "label": "v1"}]
    assert len(result["overlay"]["features"]) == 1
    assert result["overlay"]["features"][0]["geometry"]["coordinates"][0] == 103


def test_published_facilities_are_not_truncated_to_neighbour_graph():
    from flashflood_data.serving.impact import explain

    release = SimpleNamespace(snapshot=lambda name: 15)

    def query(sql, **_kwargs):
        assert "FOR VERSION AS OF 15" in sql
        assert "is_current" in sql
        return [
            {
                "id": "a",
                "label": "Trạm A",
                "geometry_json": '{"type":"Point","coordinates":[104,21]}',
            }
        ]

    rows, features = explain.published_facilities(
        SimpleNamespace(trino=SimpleNamespace(query=query)), release, ["a", "b"]
    )
    assert rows == [{"id": "a", "label": "Trạm A"}, {"id": "b", "label": "b"}]
    assert features[0]["properties"]["id"] == "a"


def test_routing_network_cache_follows_static_pins_not_release_id(monkeypatch):
    import json

    from flashflood_data.serving.routing.release import ACCESS, PROFILE, ROAD, ReleaseRoadService

    service = ReleaseRoadService(None, None, None)
    monkeypatch.setattr(service, "_prepare_network", lambda *_: object())

    def manifest(release, profile_pin):
        return {
            "release_id": release,
            "routing_profile_version": "v1",
            "access_build_version": "a",
            "road_version": "r",
            "routing_policy_id": "experimental",
            "input_snapshot_refs": json.dumps(
                [
                    {"table_name": table, "iceberg_snapshot_id": pin}
                    for table, pin in [(ROAD, 1), (PROFILE, profile_pin), (ACCESS, 3)]
                ]
            ),
        }

    preview = service.network_for(manifest(None, 2), "car")
    assert preview is service.network_for(manifest("final", 2), "car")
    assert preview is not service.network_for(manifest("new", 4), "car")
