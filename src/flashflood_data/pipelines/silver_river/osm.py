"""Conservative map attribution from pinned OSM waterway geometry."""

OSM_SOURCE_ID = "geofabrik_vietnam_snapshot"
_RIVER_BUFFER_M = 100
_MIN_WAY_COVERAGE = 0.2
_MIN_REACH_COVERAGE = 0.6


def select_osm_object(osm, source_objects):
    """Use one available OSM revision with parsed rows in the pinned table."""
    from pyspark.sql import functions as F

    candidates = (
        source_objects.filter(
            (F.col("source_id") == OSM_SOURCE_ID) & (F.col("status") == "available")
        )
        .select("object_id", "retrieved_at", "first_seen_at")
        .join(osm.select("object_id"), "object_id", "left_semi")
        .withColumn("published_at", F.coalesce("first_seen_at", "retrieved_at"))
        .orderBy(F.desc("retrieved_at"), F.desc("published_at"), "object_id")
        .limit(2)
        .collect()
    )
    if not candidates:
        return None
    if len(candidates) == 2 and candidates[0][1:3] == candidates[1][1:3]:
        raise ValueError("ambiguous parsed OSM revisions for River attribution")
    return candidates[0].object_id


def enrich_reach_attribution(reaches, osm, *, object_id, config):
    """Attribute only well covered reaches, keeping the HydroRIVERS reach grain."""
    from pyspark.sql import functions as F

    keys = ("river_reach_id", "river_version")
    project = (
        f"ST_Transform(ST_GeomFromWKB(geometry_wkb),"
        f"'{config.target_crs}','{config.measurement_crs}')"
    )
    ways = (
        osm.filter(
            (F.col("object_id") == object_id)
            & (F.col("osm_type") == "way")
            & F.col("quality_status").isin("passed", "warning")
            & F.col("geometry_wkb").isNotNull()
            & (F.upper("crs") == config.target_crs)
            & F.get_json_object("tags_json", "$.waterway").isin("river", "stream")
        )
        .select(
            F.col("osm_id").alias("_way"),
            F.trim(F.get_json_object("tags_json", "$.name")).alias("_name"),
            F.expr(project).alias("_way_geom"),
        )
        .filter(
            "ST_GeometryType(_way_geom) IN "
            "('ST_LineString','LineString','ST_MultiLineString','MultiLineString') "
            "AND NOT ST_IsEmpty(_way_geom) AND ST_IsValid(_way_geom)"
        )
        .withColumn("_corridor", F.expr(f"ST_Buffer(_way_geom, {_RIVER_BUFFER_M})"))
    )
    river = reaches.select(*keys, F.expr(project).alias("_reach_geom"))
    matches = (
        river.join(ways, F.expr("ST_Intersects(_reach_geom, _corridor)"), "inner")
        .withColumn("_reach_length", F.expr("ST_Length(_reach_geom)"))
        .withColumn(
            "_covered",
            F.expr(
                "ST_Intersection(_reach_geom, "
                f"CASE WHEN _reach_length * 0.15 < {_RIVER_BUFFER_M} "
                "THEN ST_Buffer(_way_geom, _reach_length * 0.15) ELSE _corridor END)"
            ),
        )
        .filter(F.expr(f"ST_Length(_covered) >= {_MIN_WAY_COVERAGE} * _reach_length"))
        .withColumn("_name", F.when(F.length("_name") > 0, F.col("_name")))
    )
    # Union the covered parts before measuring name coverage. Parallel ways
    # and duplicated coverage must not add length to the HydroRIVERS reach.
    grouped = matches.groupBy(*keys).agg(
        F.countDistinct("_way").alias("_ways"),
        F.min("_way").alias("_way"),
        F.countDistinct(F.lower("_name")).alias("_names"),
        F.min("_name").alias("_name"),
        F.max("_reach_length").alias("_length"),
        F.max(F.expr("ST_Length(_covered)")).alias("_longest_hit"),
        F.expr(
            "ST_Length(ST_Union_Aggr(CASE WHEN _name IS NOT NULL THEN _covered END))"
        ).alias("_named_length"),
    )
    attribution = grouped.select(
        *keys,
        F.when(
            (F.col("_ways") == 1)
            & (F.col("_longest_hit") >= _MIN_REACH_COVERAGE * F.col("_length")),
            F.col("_way"),
        ).alias("_osm_way_id"),
        F.when(
            (F.col("_names") == 1)
            & (F.col("_named_length") >= _MIN_REACH_COVERAGE * F.col("_length")),
            F.col("_name"),
        ).alias("_osm_name"),
    )
    return (
        reaches.join(attribution, list(keys), "left")
        .withColumn("osm_way_id", F.col("_osm_way_id"))
        .withColumn("river_name", F.coalesce("_osm_name", "river_name"))
        .drop("_osm_way_id", "_osm_name")
    )
