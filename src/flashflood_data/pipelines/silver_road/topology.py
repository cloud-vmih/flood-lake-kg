"""Build a directed road graph using shared OSM vertices with compatible grade."""

from __future__ import annotations

from itertools import pairwise
from typing import Any

from shapely import from_wkb
from shapely.geometry import LineString

from flashflood_data.pipelines.silver_road.config import RoadNetworkConfig
from flashflood_data.pipelines.silver_road.models import EDGE_COLUMNS, NODE_COLUMNS


def _vertices(wkb: bytes) -> list[tuple[float, float]]:
    return list(from_wkb(bytes(wkb)).coords)


def _split_geometry(
    wkb: bytes, shared_indexes: list[int]
) -> list[tuple[tuple[float, float], tuple[float, float], bytes, int]]:
    vertices = _vertices(wkb)
    last = len(vertices) - 1
    cuts = sorted({0, last, *shared_indexes})
    # Add one vertex to every closed segment, including a stand-alone roundabout.
    # Each resulting edge preserves its original intermediate coordinates.
    roundabout_cuts = []
    for left, right in pairwise(cuts):
        if vertices[left] == vertices[right]:
            intermediate = (left + right) // 2
            if vertices[intermediate] == vertices[left]:
                intermediate = left + 1
            roundabout_cuts.append(intermediate)
    cuts = sorted([*cuts, *roundabout_cuts])
    return [
        (vertices[left], vertices[right], LineString(vertices[left : right + 1]).wkb, left)
        for left, right in pairwise(cuts)
    ]


def _split_road_parts(roads: Any) -> Any:
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    vertices = F.udf(_vertices, "array<struct<x:double,y:double>>")
    split = F.udf(
        _split_geometry,
        "array<struct<start:struct<x:double,y:double>,end:struct<x:double,y:double>,"
        "wkb:binary,first_index:int>>",
    )
    part_keys = ["source_object_id", "osm_way_id", "part_index"]
    locations = roads.select(
        *part_keys,
        "grade_key",
        F.posexplode(vertices("geometry_wkb")).alias("_vertex_index", "_point"),
    )
    at_vertex = Window.partitionBy("source_object_id", "grade_key", "_point")
    shared = locations.withColumn("_uses", F.count(F.lit(1)).over(at_vertex))
    junctions = (
        shared.filter(F.col("_uses") > 1)
        .groupBy(*part_keys)
        .agg(F.collect_list("_vertex_index").alias("_split_indexes"))
    )
    empty = F.array().cast("array<int>")
    return roads.join(junctions, part_keys, "left").withColumn(
        "_segment",
        F.explode(split("geometry_wkb", F.coalesce(F.col("_split_indexes"), empty))),
    )


def build_road_graph(
    roads: Any, config: RoadNetworkConfig, *, road_version: str
) -> tuple[Any, Any]:
    """Return Silver node and edge DataFrames for normalized line parts."""
    from pyspark.sql import functions as F

    if not road_version.strip():
        raise ValueError("road_version must not be empty")

    def node_id(point: str) -> Any:
        return F.sha2(
            F.to_json(F.struct("source_object_id", "grade_key", F.col(point).alias("point"))),
            256,
        )

    segments = (
        _split_road_parts(roads)
        .withColumn("from_node_id", node_id("_segment.start"))
        .withColumn("to_node_id", node_id("_segment.end"))
        .withColumn("road_version", F.lit(road_version))
        .withColumn("crs", F.lit(config.target_crs))
        .withColumn("geometry_wkb", F.col("_segment.wkb"))
        .withColumn(
            "length_m",
            F.expr(
                "ST_Length(ST_Transform(ST_GeomFromWKB(geometry_wkb), "
                f"'{config.target_crs}', '{config.measurement_crs}'))"
            ),
        )
        .withColumn(
            "road_edge_id",
            F.sha2(
                F.to_json(
                    F.struct(
                        "source_object_id",
                        "osm_way_id",
                        "part_index",
                        "from_node_id",
                        "to_node_id",
                        F.col("_segment.first_index").alias("start_index"),
                        F.sha2("geometry_wkb", 256).alias("geometry_checksum"),
                    )
                ),
                256,
            ),
        )
    )

    speed = F.lit(None).cast("double")
    if config.speed_kmh_by_class:
        entries = [F.lit(value) for item in config.speed_kmh_by_class.items() for value in item]
        speed = F.element_at(F.create_map(*entries), F.col("highway_class"))
    edges = segments.withColumn("base_travel_time_s", F.col("length_m") * 3.6 / speed).select(
        *EDGE_COLUMNS, "_grade_ambiguous"
    )

    # One bounded two-element array per edge avoids evaluating graph segmentation
    # independently for starts and ends.
    endpoints = segments.select(
        "source_object_id",
        F.explode(
            F.array(
                F.struct(F.col("from_node_id").alias("id"), F.col("_segment.start").alias("point")),
                F.struct(F.col("to_node_id").alias("id"), F.col("_segment.end").alias("point")),
            )
        ).alias("_end"),
    ).select("source_object_id", F.col("_end.id").alias("road_node_id"), "_end.point")
    nodes = (
        endpoints.groupBy("source_object_id", "road_node_id", "point")
        .agg(F.count(F.lit(1)).alias("_degree"))
        .withColumn("road_version", F.lit(road_version))
        .withColumn("osm_node_id", F.lit(None).cast("long"))
        .withColumn("geometry_wkb", F.expr("ST_AsBinary(ST_Point(point.x, point.y))"))
        .withColumn("crs", F.lit(config.target_crs))
        .withColumn("elevation_m", F.lit(None).cast("double"))
        .withColumn(
            "node_type",
            F.when(F.col("_degree") > 2, "junction")
            .when(F.col("_degree") == 1, "endpoint")
            .otherwise("access_point"),
        )
        .select(*NODE_COLUMNS)
    )
    return nodes, edges
