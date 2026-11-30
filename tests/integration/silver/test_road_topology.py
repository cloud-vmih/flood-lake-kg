"""Exercise graph semantics with a local Spark runtime that has Sedona jars."""

import json
from pathlib import Path

import pytest
from shapely import from_wkb
from shapely.geometry import LineString, box

from flashflood_data.pipelines.silver_road.config import load_road_config
from flashflood_data.pipelines.silver_road.normalize import normalize_roads
from flashflood_data.pipelines.silver_road.topology import build_road_graph

ROOT = Path(__file__).parents[3]


@pytest.fixture
def spark(tmp_path):
    spark_sql = pytest.importorskip("pyspark.sql")
    spark = (
        spark_sql.SparkSession.builder.master("local[2]")
        .appName("road-topology-test")
        .config("spark.sql.warehouse.dir", str(tmp_path / "warehouse"))
        .config("spark.sql.extensions", "org.apache.sedona.sql.SedonaSqlExtensions")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    try:
        with_sedona = spark.catalog.functionExists("ST_Intersects")
        if not with_sedona:
            pytest.skip("Spark does not have the Sedona SQL extensions installed")
        yield spark
    finally:
        spark.stop()


def test_graph_joins_only_compatible_vertices_and_preserves_direction(spark):
    config = load_road_config(ROOT / "config/pipelines/silver/road_network.yaml").model_copy(
        update={"require_osm_node_refs": False}
    )
    main = [(104.0, 21.0), (104.01, 21.0), (104.02, 21.0)]
    data = [
        (1, {}, main),
        (2, {"oneway": "-1"}, [(104.01, 21.0), (104.01, 21.01)]),
        (3, {"bridge": "yes", "layer": "1"}, [(104.01, 21.0), (104.02, 21.02)]),
        (4, {}, [(104.015, 20.99), (104.015, 21.01)]),
        (5, {"oneway": "reversible"}, [(104.0175, 20.99), (104.0175, 21.01)]),
    ]
    osm = spark.createDataFrame(
        [
            (
                "osm-object",
                "way",
                str(osm_id),
                json.dumps({"highway": "primary", **tags}),
                LineString(coordinates).wkb,
                config.target_crs,
                "passed",
            )
            for osm_id, tags, coordinates in data
        ],
        "object_id string, osm_type string, osm_id string, tags_json string, "
        "geometry_wkb binary, crs string, quality_status string",
    )
    basins = spark.createDataFrame([(box(103.9, 20.9, 104.1, 21.1).wkb,)], "geometry_wkb binary")
    roads = normalize_roads(osm, basins, config)
    rejected = roads.rejected.select("osm_way_id", "_dq_rule_ids").collect()
    assert rejected == [(5, ["road_osm_oneway_supported"])]

    nodes, edges = build_road_graph(roads.accepted, config, road_version="version")
    rows = edges.collect()
    first, last = sorted(
        (row for row in rows if row.osm_way_id == 1),
        key=lambda row: from_wkb(bytes(row.geometry_wkb)).coords[0][0],
    )
    branch = next(row for row in rows if row.osm_way_id == 2)
    bridge = next(row for row in rows if row.osm_way_id == 3)
    crossing = next(row for row in rows if row.osm_way_id == 4)
    assert first.to_node_id == last.from_node_id == branch.to_node_id
    assert bridge.from_node_id != first.to_node_id
    assert crossing.from_node_id != first.to_node_id
    assert crossing.to_node_id != first.to_node_id
    assert branch.oneway is True
    assert list(from_wkb(bytes(branch.geometry_wkb)).coords) == [
        (104.01, 21.01),
        (104.01, 21.0),
    ]
    assert all(row.length_m > 0 and row.base_travel_time_s is None for row in rows)
    assert nodes.filter("node_type = 'junction'").count() == 1

    _, repartitioned_edges = build_road_graph(
        roads.accepted.repartition(3), config, road_version="version"
    )
    assert {row.road_edge_id for row in rows} == {
        row.road_edge_id for row in repartitioned_edges.select("road_edge_id").collect()
    }


def test_graph_uses_osm_node_refs_through_bridges_and_distinguishes_coincident_nodes(spark):
    config = load_road_config(ROOT / "config/pipelines/silver/road_network.yaml")
    junction = (104.01, 21.0)
    data = [
        (1, {}, [(104.0, 21.0), junction, (104.02, 21.0)], [101, 102, 103]),
        (2, {"bridge": "yes", "oneway": "-1"}, [junction, (104.01, 21.01)], [102, 104]),
        (3, {}, [junction, (104.02, 21.02)], [105, 106]),
        (4, {}, [(104.015, 20.99), (104.015, 21.01)], None),
        (5, {}, [(104.016, 20.99), (104.016, 21.01)], [107]),
    ]
    osm = spark.createDataFrame(
        [
            (
                "osm-object",
                "way",
                str(osm_id),
                json.dumps({"highway": "residential", **tags}),
                LineString(coordinates).wkb,
                refs,
                config.target_crs,
                "passed",
            )
            for osm_id, tags, coordinates, refs in data
        ],
        "object_id string, osm_type string, osm_id string, tags_json string, "
        "geometry_wkb binary, osm_node_refs array<bigint>, crs string, quality_status string",
    )
    basins = spark.createDataFrame([(box(103.9, 20.9, 104.1, 21.1).wkb,)], "geometry_wkb binary")
    roads = normalize_roads(osm, basins, config)
    rejected = roads.rejected.select("osm_way_id", "_dq_rule_ids").orderBy("osm_way_id").collect()
    assert rejected == [
        (4, ["road_osm_node_refs_aligned"]),
        (5, ["road_osm_node_refs_aligned"]),
    ]

    nodes, edges = build_road_graph(roads.accepted, config, road_version="v2")
    node_by_ref = {row.osm_node_id: row for row in nodes.collect()}
    assert node_by_ref.keys() == {101, 102, 103, 104, 105, 106}
    connected = node_by_ref[102]
    coincident = node_by_ref[105]
    assert connected.node_type == "junction"
    assert connected.geometry_wkb == coincident.geometry_wkb
    assert connected.road_node_id != coincident.road_node_id
    rows = edges.collect()
    assert len(rows) == 4
    bridge = next(row for row in rows if row.osm_way_id == 2)
    assert bridge.oneway is True
    assert bridge.from_node_id == node_by_ref[104].road_node_id
    assert bridge.to_node_id == connected.road_node_id
    assert list(from_wkb(bytes(bridge.geometry_wkb)).coords) == [(104.01, 21.01), junction]
    assert next(row for row in rows if row.osm_way_id == 3).from_node_id == coincident.road_node_id


def test_graph_rejects_conflicting_locations_for_the_same_osm_node(spark):
    config = load_road_config(ROOT / "config/pipelines/silver/road_network.yaml")
    roads = spark.createDataFrame(
        [
            (1, LineString([(104, 21), (104.01, 21), (104.02, 21)]).wkb, [101, 102, 103]),
            (2, LineString([(104, 22), (104.01, 22), (104.02, 22)]).wkb, [104, 102, 105]),
        ],
        "osm_way_id bigint, geometry_wkb binary, osm_node_refs array<bigint>",
    ).selectExpr(
        "*",
        "'osm-object' as source_object_id",
        "0 as part_index",
        "'surface:0' as grade_key",
        "'primary' as highway_class",
        "false as oneway",
        "cast(null as string) as surface",
        "cast(null as boolean) as bridge",
        "cast(null as boolean) as tunnel",
        "cast(null as boolean) as ford",
        "cast(null as string) as osm_layer",
        "false as _grade_ambiguous",
    )
    _, edges = build_road_graph(roads, config, road_version="v2")
    with pytest.raises(Exception, match="Road OSM node 102 has conflicting coordinates"):
        edges.collect()
