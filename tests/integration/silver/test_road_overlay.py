"""Synthetic Sedona overlay, executed in the Spark runtime with its Sedona jars."""

from pathlib import Path

import pytest
from shapely.geometry import LineString, Point, box

from flashflood_data.pipelines.silver_road.basin_overlay import link_roads_to_basins
from flashflood_data.pipelines.silver_road.config import load_road_config
from flashflood_data.pipelines.silver_road.spark_job import (
    external_gateway_nodes,
    scope_graph_edges,
)

ROOT = Path(__file__).resolve().parents[3]


def test_routing_scope_keeps_basin_bypass_and_boundary_connectors():
    SparkSession = pytest.importorskip("pyspark.sql").SparkSession
    spark = (
        SparkSession.builder.master("local[1]")
        .config("spark.sql.extensions", "org.apache.sedona.sql.SedonaSqlExtensions")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    try:
        if not spark.catalog.functionExists("ST_Intersects"):
            pytest.skip("Sedona SQL extensions are required")
        coords = {"start": (105., 21.), "end": (105.04, 21.), "west": (105., 21.02),
                  "east": (105.04, 21.02), "gateway": (105.06, 21.02), "remote": (105.1, 21.02)}
        edges = spark.createDataFrame(
            [
                (key, "rv", origin, target, LineString([coords[origin], coords[target]]).wkb)
                for key, origin, target in (
                    ("exit_basin", "start", "west"), ("detour", "west", "east"),
                    ("reenter_basin", "east", "end"), ("scope_connector", "east", "gateway"),
                    ("outside", "gateway", "remote"),
                )
            ],
            "road_edge_id string, road_version string, from_node_id string, to_node_id string, "
            "geometry_wkb binary",
        )
        nodes = spark.createDataFrame(
            [(key, "rv", Point(xy).wkb) for key, xy in coords.items()],
            "road_node_id string, road_version string, geometry_wkb binary",
        )
        scope = box(104.99, 20.99, 105.05, 21.03).wkb
        selected = scope_graph_edges(edges, scope)
        assert {row.road_edge_id for row in selected.collect()} == {
            "exit_basin", "detour", "reenter_basin", "scope_connector"
        }
        basins = spark.createDataFrame(
            [("basin", "bv", box(104.99, 20.99, 105.05, 21.01).wkb)],
            "basin_id string, basin_version string, geometry_wkb binary",
        )
        selected = selected.withColumn(
            "length_m",
            pytest.importorskip("pyspark.sql.functions").expr(
                "ST_Length(ST_Transform(ST_GeomFromWKB(geometry_wkb),'EPSG:4326','EPSG:32648'))"
            ),
        )
        config = load_road_config(ROOT / "config/pipelines/silver/road_network.yaml")
        relations = link_roads_to_basins(selected, basins, config).collect()
        assert {row.road_edge_id for row in relations} == {"exit_basin", "reenter_basin"}
        assert [row.intersection_ratio for row in relations] == pytest.approx([0.5, 0.5], abs=0.002)
        assert {
            row.road_node_id for row in external_gateway_nodes(nodes, selected, scope).collect()
        } == {"gateway"}
    finally:
        spark.stop()


def test_full_edges_link_to_each_overlapping_basin_and_skip_point_touches():
    pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    config = load_road_config(ROOT / "config/pipelines/silver/road_network.yaml")
    spark = (
        SparkSession.builder.master("local[1]")
        .config("spark.sql.extensions", "org.apache.sedona.sql.SedonaSqlExtensions")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    try:
        if not spark.catalog.functionExists("ST_Intersects"):
            pytest.skip("Sedona SQL extensions are required")

        def geometry(rows, schema):
            return spark.createDataFrame(rows, schema).withColumn(
                "geometry_wkb", F.expr("ST_AsBinary(ST_GeomFromWKT(wkt))")
            )

        edges = geometry(
            [
                ("cross", "rv1", "LINESTRING (104.98 21,105 21,105.02 21)"),
                ("touch", "rv1", "LINESTRING (104.98 21.01,104.99 21.01)"),
            ],
            "road_edge_id STRING, road_version STRING, wkt STRING",
        ).withColumn(
            "length_m",
            F.expr("ST_Length(ST_Transform(ST_GeomFromWKT(wkt),'EPSG:4326','EPSG:32648'))"),
        )
        basins = geometry(
            [
                (
                    "west",
                    "bv1",
                    "POLYGON ((104.99 20.99,105 20.99,105 21.01,104.99 21.01,104.99 20.99))",
                ),
                (
                    "east",
                    "bv1",
                    "POLYGON ((105 20.99,105.01 20.99,105.01 21.01,105 21.01,105 20.99))",
                ),
            ],
            "basin_id STRING, basin_version STRING, wkt STRING",
        )
        overlaps = link_roads_to_basins(edges, basins, config).collect()
        assert {(row.road_edge_id, row.basin_id) for row in overlaps} == {
            ("cross", "west"),
            ("cross", "east"),
        }
        assert sum(row.intersection_ratio for row in overlaps) == pytest.approx(0.5, abs=0.002)
    finally:
        spark.stop()
