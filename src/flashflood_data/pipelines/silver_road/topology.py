"""Build a directed road graph from OSM node references."""

from __future__ import annotations

from itertools import pairwise
from typing import Any

from shapely import from_wkb
from shapely.geometry import LineString

from flashflood_data.pipelines.silver_road.config import RoadNetworkConfig
from flashflood_data.pipelines.silver_road.models import EDGE_COLUMNS, NODE_COLUMNS
from flashflood_data.pipelines.silver_road.normalize import aligned_node_refs


def _vertices(
    wkb: bytes,
    osm_node_refs: list[int | None] | None = None,
    *,
    require_osm_node_refs: bool = False,
) -> list[tuple[float, float]]:
    vertices = list(from_wkb(bytes(wkb)).coords)
    if require_osm_node_refs and not aligned_node_refs(osm_node_refs, len(vertices)):
        raise ValueError("Road geometry requires aligned OSM node references")
    return vertices


def _split_geometry(
    wkb: bytes, shared_indexes: list[int], osm_node_refs: list[int] | None = None
) -> list[tuple[tuple[float, float], tuple[float, float], bytes, int, int | None, int | None]]:
    vertices = _vertices(wkb)
    identities = osm_node_refs if osm_node_refs is not None else vertices
    last = len(vertices) - 1
    cuts = sorted({0, last, *shared_indexes})
    segments = []
    for left, right in pairwise(cuts):
        spans = [(left, right)]
        if vertices[left] == vertices[right]:
            intermediate = (left + right) // 2
            if vertices[intermediate] == vertices[left]:
                intermediate = next(
                    (
                        index
                        for index in range(left + 1, right)
                        if vertices[index] != vertices[left]
                    ),
                    None,
                )
            if intermediate is None:
                # Keep coincident junctions distinct without emitting a zero-length edge.
                continue
            if identities[left] == identities[right]:
                # Split closed edges, including roundabouts, at a distinct position.
                spans = [(left, intermediate), (intermediate, right)]
        for start, end in spans:
            segments.append(
                (
                    vertices[start],
                    vertices[end],
                    LineString(vertices[start : end + 1]).wkb,
                    start,
                    osm_node_refs[start] if osm_node_refs is not None else None,
                    osm_node_refs[end] if osm_node_refs is not None else None,
                )
            )
    return segments


def _split_road_parts(roads: Any, *, require_osm_node_refs: bool) -> Any:
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    vertices = F.udf(_vertices, "array<struct<x:double,y:double>>")
    vertex_columns = ["geometry_wkb"]
    if require_osm_node_refs:
        vertices = F.udf(
            lambda wkb, refs: _vertices(wkb, refs, require_osm_node_refs=True),
            "array<struct<x:double,y:double>>",
        )
        vertex_columns.append("osm_node_refs")
    split = F.udf(
        _split_geometry,
        "array<struct<start:struct<x:double,y:double>,end:struct<x:double,y:double>,"
        "wkb:binary,first_index:int,start_ref:bigint,end_ref:bigint>>",
    )
    part_keys = ["source_object_id", "osm_way_id", "part_index"]
    locations = roads.select(
        *part_keys,
        "grade_key",
        *vertex_columns[1:],
        F.posexplode(vertices(*vertex_columns)).alias("_vertex_index", "_point"),
    )
    if require_osm_node_refs:
        locations = locations.withColumn(
            "_osm_node_ref", F.get("osm_node_refs", F.col("_vertex_index"))
        )
        at_vertex = Window.partitionBy("source_object_id", "_osm_node_ref")
    else:
        at_vertex = Window.partitionBy("source_object_id", "grade_key", "_point")
    shared = locations.withColumn("_uses", F.count(F.lit(1)).over(at_vertex)).filter(
        F.col("_uses") > 1
    )
    if require_osm_node_refs:
        shared = shared.withColumn(
            "_vertex_index",
            F.when(
                F.min("_point").over(at_vertex) != F.max("_point").over(at_vertex),
                F.raise_error(
                    F.concat(
                        F.lit("Road OSM node "),
                        F.col("_osm_node_ref").cast("string"),
                        F.lit(" has conflicting coordinates"),
                    )
                ),
            ).otherwise(F.col("_vertex_index")),
        )
    junctions = shared.groupBy(*part_keys).agg(
        F.collect_list("_vertex_index").alias("_split_indexes")
    )
    empty = F.array().cast("array<int>")
    split_args = ["geometry_wkb", F.coalesce(F.col("_split_indexes"), empty), *vertex_columns[1:]]
    return roads.join(junctions, part_keys, "left").withColumn(
        "_segment",
        F.explode(split(*split_args)),
    )


def build_road_graph(
    roads: Any, config: RoadNetworkConfig, *, road_version: str
) -> tuple[Any, Any]:
    """Return Silver node and edge DataFrames for normalized line parts."""
    from pyspark.sql import functions as F

    if not road_version.strip():
        raise ValueError("road_version must not be empty")

    def node_id(side: str) -> Any:
        if config.require_osm_node_refs:
            key = F.struct("source_object_id", F.col(f"_segment.{side}_ref").alias("osm_node_id"))
        else:
            key = F.struct(
                "source_object_id", "grade_key", F.col(f"_segment.{side}").alias("point")
            )
        return F.sha2(F.to_json(key), 256)

    segments = (
        _split_road_parts(roads, require_osm_node_refs=config.require_osm_node_refs)
        .withColumn("from_node_id", node_id("start"))
        .withColumn("to_node_id", node_id("end"))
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
    def endpoint(id_column: str, side: str) -> Any:
        return F.struct(
            F.col(id_column).alias("road_node_id"),
            F.col(f"_segment.{side}").alias("point"),
            F.col(f"_segment.{side}_ref").alias("osm_node_id"),
        )

    endpoints = segments.select(
        "source_object_id",
        F.explode(F.array(endpoint("from_node_id", "start"), endpoint("to_node_id", "end"))).alias(
            "_end"
        ),
    ).select("source_object_id", "_end.*")
    nodes = (
        endpoints.groupBy("source_object_id", "road_node_id", "osm_node_id", "point")
        .agg(F.count(F.lit(1)).alias("_degree"))
        .withColumn("road_version", F.lit(road_version))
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
