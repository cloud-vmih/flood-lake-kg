"""Join complete road edges to the basin polygons they cross."""

from typing import Any

from flashflood_data.pipelines.silver_road.config import RoadNetworkConfig
from flashflood_data.pipelines.silver_road.models import BASIN_COLUMNS


def link_roads_to_basins(edges: Any, basins: Any, config: RoadNetworkConfig) -> Any:
    from pyspark.sql import functions as F

    roads = edges.select(
        "road_edge_id",
        "road_version",
        "length_m",
        F.expr("ST_GeomFromWKB(geometry_wkb)").alias("_road"),
    )
    polygons = basins.select(
        "basin_id",
        "basin_version",
        F.expr("ST_GeomFromWKB(geometry_wkb)").alias("_basin"),
    )
    length_sql = (
        f"ST_Length(ST_Intersection(ST_Transform(_road, '{config.target_crs}', "
        f"'{config.measurement_crs}'), ST_Transform(_basin, '{config.target_crs}', "
        f"'{config.measurement_crs}')))"
    )
    return (
        roads.join(polygons, F.expr("ST_Intersects(_road, _basin)"))
        # A WGS84 point touch can produce a tiny overlap when the vertices
        # on either side are projected independently into straight UTM lines.
        .filter(F.expr("ST_Length(ST_Intersection(_road, _basin)) > 0"))
        .withColumn("length_inside_m", F.expr(length_sql))
        .filter(F.col("length_inside_m") > 0)
        .withColumn("intersection_ratio", F.col("length_inside_m") / F.col("length_m"))
        .withColumn("geometry_processing_version", F.lit(config.geometry_processing_version))
        .withColumn("quality_status", F.lit("passed"))
        .select(*BASIN_COLUMNS)
    )
