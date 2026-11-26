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


def test_graph_joins_only_compatible_vertices_and_preserves_direction(tmp_path):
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
        config = load_road_config(ROOT / "config/pipelines/silver/road_network.yaml")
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
        basins = spark.createDataFrame(
            [(box(103.9, 20.9, 104.1, 21.1).wkb,)], "geometry_wkb binary"
        )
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
    finally:
        spark.stop()
