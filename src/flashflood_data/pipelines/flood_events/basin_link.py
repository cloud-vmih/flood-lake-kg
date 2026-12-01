"""Event-to-basin links: reference geometry checks and production Sedona overlay."""

from flashflood_data.pipelines.flood_events.frames import independent_frame
from flashflood_data.pipelines.flood_events.serialization import geometry_bytes

# Explicit definitions avoid Sedona's remote EPSG lookup in an offline Spark runtime.
_WGS84_PROJ = "+proj=longlat +datum=WGS84 +no_defs"
_AREA_PROJ = "+proj=cea +lat_ts=30 +lon_0=0 +x_0=0 +y_0=0 +datum=WGS84 +units=m +no_defs"


def link_event_basins(event, basins, *, method_version="v1"):
    from pyproj import Transformer
    from shapely import from_wkb
    from shapely.ops import transform

    if not event.get("geometry_wkb"):
        return []
    kind = event["geometry_kind"]
    if kind not in {"footprint", "point", "admin"}:
        raise ValueError("unsupported event geometry evidence")
    if kind == "footprint" and not event.get("footprint_verified"):
        raise ValueError("footprint must be verified")
    geom = from_wkb(geometry_bytes(event["geometry_wkb"]))
    if not geom.is_valid or geom.is_empty:
        raise ValueError("invalid event geometry")
    to_wgs84 = Transformer.from_crs(event["crs"], "EPSG:4326", always_xy=True).transform
    geom = transform(to_wgs84, geom)
    metric = Transformer.from_crs("EPSG:4326", "EPSG:6933", always_xy=True).transform
    result = []
    for basin in basins:
        polygon = from_wkb(geometry_bytes(basin["geometry_wkb"]))
        polygon = transform(
            Transformer.from_crs(
                basin.get("crs", "EPSG:4326"), "EPSG:4326", always_xy=True
            ).transform,
            polygon,
        )
        hit = polygon.covers(geom) if kind == "point" else polygon.intersects(geom)
        if not hit:
            continue
        area = (
            transform(metric, polygon.intersection(geom)).area / 1e6
            if kind == "footprint"
            else None
        )
        if kind == "footprint" and area <= 0:
            continue
        result.append(
            {
                "flood_event_id": event["flood_event_id"],
                "event_revision": event["event_revision"],
                "basin_id": basin["basin_id"],
                "basin_version": basin["basin_version"],
                "relation_type": {
                    "footprint": "footprint_intersection",
                    "point": "point_location",
                    "admin": "admin_reference",
                }[kind],
                "method": "covers" if kind == "point" else "intersection",
                "method_version": method_version,
                "confidence": 1.0 if kind != "admin" else 0.5,
                "affected_area_km2": area,
                "footprint_verified": kind == "footprint",
                "quality_status": "passed",
            }
        )
    result = list(
        {(r["basin_id"], r["basin_version"], r["relation_type"]): r for r in result}.values()
    )
    if kind == "footprint" and sum(r["affected_area_km2"] for r in result) > transform(
        metric, geom
    ).area / 1e6 * (1 + 1e-6):
        raise ValueError("basin overlaps overcount verified footprint area")
    return sorted(result, key=lambda r: (r["basin_id"], r["basin_version"]))


def link_event_basin_frame(events, basins, *, method_version="v1"):
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    # Keep Iceberg metadata/nullability rewrites outside Sedona's spatial plan.
    # The boundary remains partitioned on executors, including binary geometry.
    events = independent_frame(events)
    basins = independent_frame(basins)
    e = events.withColumn(
        "_event_geom", F.expr("ST_Transform(ST_GeomFromWKB(geometry_wkb), crs, 'EPSG:4326')")
    ).alias("e")
    b = basins.withColumn(
        "_basin_geom", F.expr("ST_Transform(ST_GeomFromWKB(geometry_wkb), crs, 'EPSG:4326')")
    ).alias("b")
    condition = "CASE WHEN e.geometry_kind = 'point' THEN ST_Covers(b._basin_geom, e._event_geom) ELSE ST_Intersects(b._basin_geom, e._event_geom) END"
    joined = e.join(b, F.expr(condition), "inner")
    area = f"ST_Area(ST_Transform(ST_Intersection(b._basin_geom, e._event_geom), '{_WGS84_PROJ}', '{_AREA_PROJ}')) / 1000000.0"
    linked = (
        joined.select(
            F.col("e.flood_event_id").alias("flood_event_id"),
            F.col("e.event_revision").alias("event_revision"),
            F.col("b.basin_id").alias("basin_id"),
            F.col("b.basin_version").alias("basin_version"),
            F.expr(
                "CASE e.geometry_kind WHEN 'footprint' THEN 'footprint_intersection' WHEN 'point' THEN 'point_location' ELSE 'admin_reference' END"
            ).alias("relation_type"),
            F.when(F.col("e.geometry_kind") == "point", F.lit("covers"))
            .otherwise(F.lit("intersection"))
            .alias("method"),
            F.lit(method_version).alias("method_version"),
            F.when(F.col("e.geometry_kind") == "admin", F.lit(0.5))
            .otherwise(F.lit(1.0))
            .alias("confidence"),
            F.when(
                (F.col("e.geometry_kind") == "footprint") & F.col("e.footprint_verified"),
                F.expr(area),
            ).alias("affected_area_km2"),
            F.col("e.footprint_verified").alias("footprint_verified"),
            F.lit("passed").alias("quality_status"),
            F.lit(True).alias("_basin_valid"),
            F.when(
                F.col("e.geometry_kind") == "footprint",
                F.expr(
                    f"ST_Area(ST_Transform(e._event_geom, '{_WGS84_PROJ}', '{_AREA_PROJ}')) / 1000000.0"
                ),
            ).alias("_footprint_area"),
        )
        .filter(
            (F.col("relation_type") != "footprint_intersection") | (F.col("affected_area_km2") > 0)
        )
        .dropDuplicates(
            ["flood_event_id", "event_revision", "basin_id", "basin_version", "relation_type"]
        )
    )

    # Shared DQ rejects overcount from overlapping basin polygons before publication.
    total = F.sum("affected_area_km2").over(Window.partitionBy("flood_event_id", "event_revision"))
    return linked.withColumn(
        "_footprint_total_valid",
        (F.col("relation_type") != "footprint_intersection")
        | (total <= F.col("_footprint_area") * F.lit(1.000001)),
    ).drop("_footprint_area")
