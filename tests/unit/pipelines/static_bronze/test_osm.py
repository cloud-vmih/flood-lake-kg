"""OSM Bronze parsing keeps only configured flood-relevant features."""

import json
from pathlib import Path

import osmium
import pytest
from shapely import from_wkb
from shapely.geometry import Polygon, box

from flashflood_data.pipelines.static_bronze.osm import (
    OsmAoi,
    OsmSelection,
    _bronze_row,
    iter_osm_batches,
    load_osm_aoi,
    load_osm_selection,
)

FIXTURE = Path(__file__).parents[3] / "fixtures" / "osm" / "sample.osm.pbf"
ROOT = Path(__file__).parents[4]


@pytest.fixture
def roads_pbf(tmp_path: Path) -> Path:
    path = tmp_path / "roads.osm.pbf"
    with osmium.SimpleWriter(path) as writer:
        for node_id, coordinates in (
            (9000000001, (103.1234567, 21.9876543)),
            (9000000002, (103.2, 21.9876543)),
            (9000000003, (103.2, 21.9876543)),
            (9000000004, (103.3, 22.1)),
            (9000000005, (104.1, 22.1)),
            (9000000006, (104.2, 22.2)),
        ):
            writer.add_node(osmium.osm.mutable.Node(id=node_id, location=coordinates))
        inside = [9000000001, 9000000004]
        outside = [9000000005, 9000000006]
        area = [9000000001, 9000000002, 9000000004, 9000000001]
        for way_id, tags, nodes in (
            (
                101,
                {"highway": "residential", "name": "Hẻm A"},
                [9000000004, 9000000003, 9000000002, 9000000001],
            ),
            (102, {"highway": "residential"}, [9000000004, 9999999999, 9000000001]),
            (103, {"highway": "residential"}, [9000000004, 9000000004, 9000000001]),
            (104, {"waterway": "stream"}, inside),
            (
                105,
                {"highway": "residential", "area": "yes", "waterway": "stream"},
                area,
            ),
            (106, {"highway": "residential", "area": "yes"}, area),
            (107, {"waterway": "stream"}, outside),
            (108, {"highway": "footway", "railway": "rail"}, outside),
            (109, {"highway": "track", "bridge": "yes"}, outside),
            (110, {"highway": "track", "ford": "yes"}, outside),
            (111, {"highway": "track", "tunnel": "culvert"}, outside),
            (112, {"highway": "track", "tunnel": "yes", "railway": "rail"}, outside),
            (113, {"highway": "footway", "bridge": "yes"}, inside),
            (114, {"highway": "footway", "bridge": "yes"}, outside),
            (115, {"highway": "tertiary"}, outside),
            (116, {"highway": "track", "bridge": "no", "waterway": "stream"}, outside),
            (3000000106, {"highway": "residential"}, outside),
        ):
            writer.add_way(osmium.osm.mutable.Way(id=way_id, tags=tags, nodes=nodes))
    return path


ROAD_TEST_SELECTION = OsmSelection(
    version="test-v1",
    groups={
        "local_road": {"highway": ("residential",)},
        "critical_transport": {
            "highway": ("tertiary",),
            "railway": ("rail",),
            "bridge": ("*",),
            "ford": ("*",),
        },
        "hydraulic_structure": {"tunnel": ("culvert",)},
        "hydrology": {"waterway": ("stream",)},
    },
)


def test_osm_parser_retains_ordered_refs_at_repeated_coordinates(roads_pbf: Path) -> None:
    batches = list(
        iter_osm_batches(
            roads_pbf,
            object_id="osm-object",
            run_id="parse-1",
            parser_version="v1",
            selection=ROAD_TEST_SELECTION,
            aoi=box(103, 21, 104, 23),
            batch_size=4,
        )
    )
    rows = {row["osm_id"]: row for batch in batches for row in batch}

    assert [len(batch) for batch in batches] == [4, 2]
    assert rows["101"]["osm_node_refs"] == [9000000004, 9000000003, 9000000002, 9000000001]
    assert list(from_wkb(rows["101"]["geometry_wkb"]).coords) == [
        (103.3, 22.1),
        (103.2, 21.9876543),
        (103.2, 21.9876543),
        (103.1234567, 21.9876543),
    ]
    assert json.loads(rows["101"]["tags_json"])["name"] == "Hẻm A"
    assert rows["103"]["osm_node_refs"] == [9000000004, 9000000004, 9000000001]


def test_osm_parser_emits_null_refs_when_alignment_or_feature_type_fails(roads_pbf: Path) -> None:
    batches = iter_osm_batches(
        roads_pbf,
        object_id="osm-object",
        run_id="parse-1",
        parser_version="v1",
        selection=ROAD_TEST_SELECTION,
        aoi=box(103, 21, 104, 23),
    )
    rows = {row["osm_id"]: row for batch in batches for row in batch}

    assert from_wkb(rows["102"]["geometry_wkb"]).geom_type == "LineString"
    assert rows["102"]["osm_node_refs"] is None
    assert rows["104"]["osm_node_refs"] is None
    assert from_wkb(rows["105"]["geometry_wkb"]).geom_type == "MultiPolygon"
    assert rows["105"]["osm_node_refs"] is None
    assert "106" not in rows
    assert rows["113"]["osm_node_refs"] is None


def test_osm_parser_extends_only_road_lines_to_the_road_aoi(roads_pbf: Path) -> None:
    batches = iter_osm_batches(
        roads_pbf,
        object_id="osm-object",
        run_id="parse-1",
        parser_version="v1",
        selection=ROAD_TEST_SELECTION,
        aoi=box(103, 21, 104, 23),
        road_aoi=box(104, 22, 105, 23),
    )
    rows = {row["osm_id"]: row for batch in batches for row in batch}

    road_scope_only = {"109", "110", "111", "115", "3000000106"}
    assert set(rows) == {"101", "102", "103", "104", "105", "113"} | road_scope_only
    for way_id in road_scope_only:
        assert rows[way_id]["osm_node_refs"] == [9000000005, 9000000006]


def test_osm_parser_preserves_duplicate_ways_with_null_refs(tmp_path: Path) -> None:
    path = tmp_path / "duplicates.osm.pbf"
    with osmium.SimpleWriter(path) as writer:
        for node_id, coordinates in (
            (1, (103.1, 21.1)),
            (2, (103.2, 21.1)),
            (3, (103.2, 21.1)),
        ):
            writer.add_node(osmium.osm.mutable.Node(id=node_id, location=coordinates))
        for version, nodes in ((1, [1, 2]), (2, [1, 3])):
            writer.add_way(
                osmium.osm.mutable.Way(
                    id=42, version=version, tags={"highway": "residential"}, nodes=nodes
                )
            )

    batches = iter_osm_batches(
        path,
        object_id="osm-object",
        run_id="parse-1",
        parser_version="v1",
        selection=ROAD_TEST_SELECTION,
        aoi=box(103, 21, 104, 22),
    )
    rows = [row for batch in batches for row in batch]

    assert [(row["osm_id"], row["osm_node_refs"]) for row in rows] == [("42", None), ("42", None)]


def test_osm_selection_matches_flood_and_critical_facility_tags(tmp_path: Path) -> None:
    policy = tmp_path / "osm.yaml"
    policy.write_text(
        """
version: v1
groups:
  hydrology:
    waterway: ["*"]
  critical_facility:
    amenity: [hospital, fire_station]
""".strip(),
        encoding="utf-8",
    )

    selection = load_osm_selection(policy)

    assert selection.matching_groups({"waterway": "stream"}) == ("hydrology",)
    assert selection.matching_groups({"amenity": "hospital"}) == ("critical_facility",)
    assert selection.matching_groups({"amenity": "cafe"}) == ()
    assert selection.matching_groups({"waterway": "no"}) == ()


def test_osm_aoi_is_loaded_as_wgs84_with_a_geometry_fingerprint(tmp_path: Path) -> None:
    import geopandas as gpd

    path = tmp_path / "exposure_aoi.geoparquet"
    gpd.GeoDataFrame(
        {"aoi": ["exposure"], "geometry": [box(103.0, 20.0, 105.0, 22.0)]},
        crs="EPSG:4326",
    ).to_crs("EPSG:3857").to_parquet(path)

    first = load_osm_aoi(path)
    second = load_osm_aoi(path)

    assert isinstance(first, OsmAoi)
    assert first.geometry.bounds == pytest.approx((103.0, 20.0, 105.0, 22.0))
    assert first.version == second.version
    assert first.version.startswith("exposure-")


def test_osm_parser_reads_real_pbf_and_keeps_complete_tags() -> None:
    selection = OsmSelection(
        version="test-v1",
        groups={"critical_facility": {"amenity": ("post_box",)}},
    )

    batches = list(
        iter_osm_batches(
            FIXTURE,
            object_id="osm-object",
            run_id="parse-1",
            parser_version="v1",
            selection=selection,
            aoi=box(-0.24, 51.76, -0.22, 51.78),
            batch_size=1,
        )
    )

    rows = [row for batch in batches for row in batch]
    assert len(rows) == 1
    assert rows[0]["osm_type"] == "node"
    assert rows[0]["osm_id"] == "818056434"
    assert json.loads(rows[0]["tags_json"])["amenity"] == "post_box"
    assert rows[0]["geometry_wkb"]
    assert rows[0]["crs"] == "EPSG:4326"
    assert rows[0]["osm_node_refs"] is None
    assert len(rows[0]["bbox_wgs84"]) == 4
    assert rows[0]["quality_status"] == "passed"


def test_osm_parser_excludes_selected_tags_outside_exposure_aoi() -> None:
    selection = OsmSelection(
        version="test-v1",
        groups={"critical_facility": {"amenity": ("post_box",)}},
    )

    batches = list(
        iter_osm_batches(
            FIXTURE,
            object_id="osm-object",
            run_id="parse-1",
            parser_version="v1",
            selection=selection,
            aoi=box(103.0, 20.0, 105.0, 22.0),
            batch_size=1,
        )
    )

    assert batches == []


def test_osm_selection_rejects_invalid_empty_policy() -> None:
    with pytest.raises(ValueError, match="group"):
        OsmSelection(version="v1", groups={})


def test_osm_parser_repairs_invalid_geometry_and_marks_warning() -> None:
    bow_tie = Polygon([(103, 21), (104, 22), (104, 21), (103, 22), (103, 21)])

    row = _bronze_row(
        "multipolygons",
        {"osm_id": 42, "osm_way_id": None, "all_tags": "{}", "geometry": bow_tie.wkb},
        geometry_name="geometry",
        crs="EPSG:4326",
        object_id="osm-object",
        run_id="run-1",
        parser_version="v2",
    )

    assert row["quality_status"] == "warning"
    assert row["_dq_warning_codes"] == ("geometry_repaired",)


def test_production_osm_policy_selects_required_facilities_and_flood_features() -> None:
    selection = load_osm_selection(ROOT / "config" / "pipelines" / "static_bronze_osm.yaml")

    assert selection.matching_groups({"waterway": "river"}) == ("hydrology",)
    assert selection.matching_groups({"bridge": "yes"}) == ("critical_transport",)
    assert selection.matching_groups({"amenity": "hospital"}) == ("critical_facility",)
    assert selection.matching_groups({"amenity": "college"}) == ("critical_facility",)
    assert selection.matching_groups({"amenity": "university"}) == ("critical_facility",)
    assert selection.matching_groups({"power": "substation"}) == ("critical_facility",)
    assert selection.matching_groups({"amenity": "cafe"}) == ()


def test_routing_osm_retains_settlement_tags_and_full_connector(tmp_path):
    path = tmp_path / "routing.osm.pbf"
    road_tags = {
        "highway": "tertiary", "access": "yes", "vehicle": "destination",
        "motor_vehicle": "yes", "motorcar": "yes", "maxspeed": "50",
        "maxspeed:backward": "40", "motorcar:forward": "no", "surface": "gravel",
        "smoothness": "bad",
    }
    with osmium.SimpleWriter(path) as writer:
        for node_id, x, tags in (
            (1, 105.03, {"place": "hamlet"}),
            (2, 105.07, {"place": "city"}),
            (3, 105.02, {"place": "suburb"}),
        ):
            writer.add_node(osmium.osm.mutable.Node(id=node_id, location=(x, 21.0), tags=tags))
        writer.add_way(osmium.osm.mutable.Way(id=101, tags=road_tags, nodes=[1, 2]))
        writer.add_way(osmium.osm.mutable.Way(id=102, tags={"waterway": "river"}, nodes=[1, 2]))

    rows = {
        (row["osm_type"], row["osm_id"]): row
        for batch in iter_osm_batches(
            path,
            object_id="osm",
            run_id="parse",
            parser_version="v3-routing-inputs",
            selection=load_osm_selection(ROOT / "config/pipelines/static_bronze_osm.yaml"),
            aoi=box(104.98, 20.98, 105.0, 21.02),
            routing_aoi=box(105.01, 20.98, 105.05, 21.02),
        )
        for row in batch
    }
    assert set(rows) == {("node", "1"), ("way", "101"), ("way", "102")}
    road = rows["way", "101"]
    assert road["osm_node_refs"] == [1, 2]
    assert json.loads(road["tags_json"]) == road_tags
