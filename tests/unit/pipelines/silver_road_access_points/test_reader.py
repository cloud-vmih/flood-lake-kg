import json

from shapely import to_wkb
from shapely.geometry import LineString, Point, Polygon

from flashflood_data.pipelines.silver_road_access_points import reader


def test_osm_settlement_and_shelter_remain_distinct_from_verified_catalog_locations():
    settlement, = reader.settlement_points([{
        "osm_type": "way",
        "osm_id": "101",
        "geometry_wkb": to_wkb(Polygon([(0, 0), (2, 0), (2, 2), (0, 0)])),
        "tags_json": '{"place":"village"}',
        "crs": "EPSG:4326",
        "object_id": "osm-object",
        "parser_version": "osm-v1",
    }])
    shelter, = reader.facility_points([{
        "facility_id": "f1", "facility_type": "shelter", "facility_version": "2026",
        "geometry_wkb": to_wkb(Point(1, 1)), "crs": "EPSG:4326", "source_object_id": "osm-object",
    }])
    reviewed, = reader.reviewed_points(json.dumps({
        "type": "FeatureCollection", "features": [{
            "type": "Feature", "id": "site-1", "geometry": {"type": "Point", "coordinates": [1, 1]},
            "properties": {"point_type": "facility", "facility_type": "shelter",
                           "verified_evacuation": True},
        }],
    }).encode(), "catalog-v1")
    assert settlement.source_feature_id == "way/101"
    assert settlement.position_method == "representative_point"
    assert shelter.destination_group == "shelter"
    assert shelter.is_verified_evacuation_site is False
    assert reviewed.is_verified_evacuation_site is True


def test_boundary_crossing_preserves_an_unverified_exit_on_the_pinned_edge():
    scope = Polygon([(0, 0), (10, 0), (10, 10), (0, 10)])
    edge = {
        "road_edge_id": "escape", "geometry_wkb": to_wkb(LineString([(5, 5), (15, 5)])),
        "crs": "EPSG:4326", "source_object_id": "graph-osm",
    }
    edge.update(from_node_id="inside", to_node_id="outside")
    nodes = [
        {"road_node_id": "inside", "geometry_wkb": to_wkb(Point(5, 5)),
         "crs": "EPSG:4326", "source_object_id": "graph-osm"},
        {"road_node_id": "outside", "geometry_wkb": to_wkb(Point(15, 5)),
         "crs": "EPSG:4326", "source_object_id": "graph-osm"},
    ]
    gateway, = reader.boundary_gateways([edge], nodes, scope, "aoi-v1")

    assert gateway.point.equals(Point(15, 5))
    assert gateway.source_feature_id == "boundary/outside"
    assert gateway.road_edge_id == "escape"
    assert gateway.anchor_fraction == 1.0
    assert gateway.surveyed is False


def test_unverified_supplements_have_stable_identity_and_no_verification_override():
    import pytest
    payload = {"type":"FeatureCollection", "features":[{
        "type":"Feature","id":"geonames/100","geometry":{"type":"Point","coordinates":[104,21]},
        "properties":{"point_type":"settlement", "name":"Bản A","evidence":"PPL"},
    }]}
    def load():
        return list(reader.supplemental_points(json.dumps(payload).encode(), "v1"))
    point, = load()
    assert point.source_feature_id == "geonames/100"
    assert not point.is_verified_evacuation_site
    payload["features"][0]["properties"]["verified_evacuation"] = True
    with pytest.raises(ValueError):
        load()
