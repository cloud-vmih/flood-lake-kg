"""Synthetic Sedona overlay, executed in the Spark runtime with its Sedona jars."""

from pathlib import Path

import pytest

from flashflood_data.pipelines.silver_road.basin_overlay import link_roads_to_basins
from flashflood_data.pipelines.silver_road.config import load_road_config

ROOT = Path(__file__).resolve().parents[3]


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
