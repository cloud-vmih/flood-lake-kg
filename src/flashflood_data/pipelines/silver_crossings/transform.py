"""Detect road–waterway intersections within the Road network's pinned area."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from flashflood_data.pipelines.silver_crossings.models import OUTPUT_COLUMNS

if TYPE_CHECKING:
    from flashflood_data.pipelines.silver_crossings.config import CrossingsConfig

ROAD_EVIDENCE = ("bridge", "tunnel", "ford", "osm_layer", "osm_way_id", "source_object_id")
PAIR_KEYS = ("road_edge_id", "road_version", "river_reach_id", "river_version")
OSM_KEYS = ("waterway_osm_id", "waterway_object_id")
OSM_INPUT_KEYS = ("osm", *OSM_KEYS)
POINT_KEYS = ("crossing_id", "geometry_wkb")
INPUT_KEYS = (
    ("road", "road_edge_id", "road_version"),
    ("river", "river_reach_id", "river_version"),
    ("basin", "basin_id", "basin_version"),
)
LINE_TYPES = ("LineString", "MultiLineString")
BASIN_TYPES = ("Polygon", "MultiPolygon")


@dataclass(frozen=True)
class CrossingDetection:
    candidates: Any
    rejected: Any
    metrics: dict[str, int]


def usable_wkb(column: Any, allowed_types: tuple[str, ...]) -> Any:
    """Catch malformed WKB on executors before using it in Sedona expressions."""
    from pyspark.sql import functions as F

    @F.udf("boolean", useArrow=False)
    def is_usable(wkb: bytes | None) -> bool:
        from shapely import from_wkb, get_srid
        from shapely.errors import GEOSException

        if not wkb:
            return False
        try:
            geometry = from_wkb(bytes(wkb))
            if (
                geometry.geom_type not in allowed_types
                or geometry.is_empty
                or not geometry.is_valid
                or get_srid(geometry) not in (0, 4326)
            ):
                return False
            min_x, min_y, max_x, max_y = geometry.bounds
            return -180 <= min_x <= max_x <= 180 and -90 <= min_y <= max_y <= 90
        except (GEOSException, ValueError):
            return False

    return is_usable(column)


def prepare_source(frame: Any, kind: str, entity: str, version: str, target_crs: str) -> Any:
    from pyspark.sql import functions as F

    columns = [entity, version, "geometry_wkb", "crs"]
    if kind == "road":
        columns.extend(ROAD_EVIDENCE)
    types = BASIN_TYPES if kind == "basin" else LINE_TYPES
    geometry_ok = usable_wkb(F.col("geometry_wkb"), types)
    return (
        frame.select(*columns)
        .distinct()
        .withColumn(
            "rejection_reason",
            F.when(~F.col("crs").eqNullSafe(target_crs), F.lit("crossing_input_crs"))
            .when(
                F.col(version).isNull() | (F.trim(version) == ""),
                F.lit("crossing_fk" if kind == "osm" else "crossing_input_version"),
            )
            .when(F.col(entity).isNull() | (F.trim(entity) == ""), F.lit("crossing_fk"))
            .when(~geometry_ok, F.lit("crossing_source_geometry")),
        )
    )


def source_geometry(frame: Any, name: str) -> Any:
    from pyspark.sql import functions as F

    return frame.filter(F.col("rejection_reason").isNull()).withColumn(
        name, F.expr("ST_Force2D(ST_GeomFromWKB(geometry_wkb))")
    )


def basin_area(basins: Any, routing_aoi_wkb: bytes | None = None) -> Any:
    from pyspark.sql import functions as F

    if routing_aoi_wkb is not None:
        return basins.agg(F.min("basin_version").alias("basin_version")).withColumn(
            "_aoi", F.call_function("ST_GeomFromWKB", F.lit(routing_aoi_wkb))
        )
    return source_geometry(basins, "_basin_geometry").agg(
        F.expr("ST_Union_Agg(_basin_geometry)").alias("_aoi"),
        F.min("basin_version").alias("basin_version"),
    )


def tag_classification(bridge: Any, tunnel: Any, ford: Any) -> tuple[Any, Any]:
    from pyspark.sql import functions as F

    bridge, tunnel, ford = (F.coalesce(tag, F.lit(False)) for tag in (bridge, tunnel, ford))
    positive_count = bridge.cast("int") + tunnel.cast("int") + ford.cast("int")
    evidence = (
        F.when(positive_count > 1, F.lit("tag_conflict"))
        .when(tunnel, F.lit("tunnel"))
        .when(bridge, F.lit("bridge"))
        .when(ford, F.lit("ford"))
        .otherwise(F.lit("geometry_only"))
    )
    crossing_type = F.when(evidence.isin("bridge", "ford"), evidence).otherwise(F.lit("unknown"))
    return crossing_type, evidence


def canonical_coordinates(point: str, precision: int) -> tuple[Any, Any]:
    from pyspark.sql import functions as F

    # Decimal casts preserve the configured scale and canonicalize negative zero.
    return tuple(
        F.round(F.expr(f"ST_{axis}({point})"), precision).cast(f"decimal(18,{precision})")
        for axis in ("X", "Y")
    )


def crossing_key() -> Any:
    from pyspark.sql import functions as F

    identity_fields = ("geometry_processing_version", "_canonical_x", "_canonical_y")
    identity = F.when(
        F.col("river_reach_id").isNotNull(), F.to_json(F.struct(*PAIR_KEYS, *identity_fields))
    ).otherwise(F.to_json(F.struct(*PAIR_KEYS, *OSM_KEYS, *identity_fields)))
    return F.concat(F.lit("crossing-"), F.sha2(identity, 256))


def metric_projection(geometry: str, config: CrossingsConfig) -> str:
    return f"ST_Transform({geometry}, '{config.target_crs}', '{config.measurement_crs}')"


def _in_aoi_envelope(frame: Any, geometry: str, aoi: Any) -> Any:
    from pyspark.sql import functions as F

    envelope = aoi.select(F.expr("ST_Envelope(_aoi)").alias("_aoi_envelope"))
    return frame.join(
        F.broadcast(envelope), F.expr(f"ST_Intersects(ST_Envelope({geometry}), _aoi_envelope)")
    ).drop("_aoi_envelope")


def _point_and_overlap_facts(pairs: Any, aoi: Any) -> Any:
    from pyspark.sql import functions as F

    return (
        pairs.withColumn("_intersection", F.expr("ST_Intersection(_road_geom, _river_geom)"))
        .crossJoin(F.broadcast(aoi))
        .withColumn(
            "_points",
            F.expr(
                "filter(ST_Dump(ST_CollectionExtract(_intersection, 1)), "
                "point -> NOT ST_IsEmpty(point))"
            ),
        )
        .withColumn("_in_aoi", F.expr("filter(_points, point -> ST_Covers(_aoi, point))"))
        .withColumn("_line", F.expr("ST_CollectionExtract(_intersection, 2)"))
        .select(
            *PAIR_KEYS,
            *OSM_KEYS,
            *ROAD_EVIDENCE,
            "basin_version",
            F.expr("transform(_in_aoi, point -> ST_AsBinary(point))").alias("_point_wkbs"),
            (F.size("_points") - F.size("_in_aoi")).alias("_outside_points"),
            F.expr(
                "CASE WHEN ST_IsEmpty(_line) THEN NULL "
                "ELSE ST_AsBinary(ST_Intersection(_line, _aoi)) END"
            ).alias("_overlap_wkb"),
        )
        .withColumn("_has_overlap", F.expr("ST_Length(ST_GeomFromWKB(_overlap_wkb)) > 0"))
    )


def _candidate_points(facts: Any, config: CrossingsConfig) -> Any:
    from pyspark.sql import functions as F

    crossing_type, tag_evidence = tag_classification(*(F.col(tag) for tag in ROAD_EVIDENCE[:3]))
    points = facts.withColumn("geometry_wkb", F.explode("_point_wkbs")).withColumn(
        "_point", F.expr("ST_GeomFromWKB(geometry_wkb)")
    )
    x, y = canonical_coordinates("_point", config.coordinate_precision)
    return (
        points.withColumn("_canonical_x", x)
        .withColumn("_canonical_y", y)
        .withColumn("geometry_processing_version", F.lit(config.geometry_processing_version))
        .withColumn("crossing_id", crossing_key())
        .withColumn("crs", F.lit(config.target_crs))
        .withColumn("crossing_type", crossing_type)
        .withColumn("deck_height_m", F.lit(None).cast("double"))
        .withColumn(
            "quality_status", F.when(crossing_type == "unknown", "warning").otherwise("passed")
        )
        .select(
            *OUTPUT_COLUMNS,
            *ROAD_EVIDENCE,
            "basin_version",
            tag_evidence.alias("tag_evidence"),
        )
        .distinct()
    )


def _overlap_rejections(facts: Any, kind: str, crs: str) -> Any:
    from pyspark.sql import functions as F

    return facts.filter(F.col("_has_overlap")).select(
        *PAIR_KEYS,
        *OSM_KEYS,
        *ROAD_EVIDENCE,
        "basin_version",
        F.col("_overlap_wkb").alias("geometry_wkb"),
        F.lit(crs).alias("crs"),
        F.lit(kind).alias("record_kind"),
        F.lit("crossing_line_overlap").alias("rejection_reason"),
    )


def _suppressed_osm_points(hydro: Any, osm: Any, config: CrossingsConfig) -> Any:
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    match_keys = [*PAIR_KEYS[:2], "crossing_type"]
    projection = metric_projection("ST_GeomFromWKB(geometry_wkb)", config)
    # Distinct points can share a rounded key. Keep their exact geometry through
    # reciprocal matching so ambiguity is preserved for quality validation.
    point_key = F.struct(*POINT_KEYS)
    hydro_locations = hydro.select(
        *match_keys, point_key.alias("hydro_key"), F.expr(projection).alias("hydro_point")
    )
    osm_locations = osm.select(
        *match_keys, point_key.alias("osm_key"), F.expr(projection).alias("osm_point")
    )
    nearby = (
        osm_locations.join(hydro_locations, match_keys)
        .filter(
            F.expr(f"ST_Distance(osm_point, hydro_point) <= {config.osm_duplicate_tolerance_m}")
        )
        .select("osm_key", "hydro_key")
        .distinct()
    )
    return (
        nearby.withColumn("_hydro_matches", F.count("*").over(Window.partitionBy("osm_key")))
        .withColumn("_osm_matches", F.count("*").over(Window.partitionBy("hydro_key")))
        .filter((F.col("_hydro_matches") == 1) & (F.col("_osm_matches") == 1))
        .select("osm_key.*")
    )


def _osm_candidates(
    road_lines: Any,
    osm_source: Any,
    hydro: Any,
    aoi: Any,
    river_version: str | None,
    config: CrossingsConfig,
    *,
    include_unknown: bool,
) -> tuple[Any, Any, dict[str, int]]:
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    osm_lines = _in_aoi_envelope(source_geometry(osm_source, "_river_geom"), "_river_geom", aoi)
    osm_lines = osm_lines.select(*OSM_KEYS, "_river_geom").persist()
    crossing_type, _ = tag_classification(*(F.col(tag) for tag in ROAD_EVIDENCE[:3]))
    road_candidates = road_lines if include_unknown else road_lines.filter(
        crossing_type.isin("bridge", "ford")
    )
    pairs = (
        road_candidates
        .join(
            osm_lines,
            (F.col("source_object_id") == F.col("waterway_object_id"))
            & F.expr("ST_Intersects(_road_geom, _river_geom)"),
        )
        .withColumn("river_reach_id", F.lit(None).cast("string"))
        .withColumn("river_version", F.lit(river_version).cast("string"))
    )
    facts = _point_and_overlap_facts(pairs, aoi).persist()
    position = Window.partitionBy(*PAIR_KEYS[:2], "geometry_wkb").orderBy(*OSM_KEYS)
    unique = (
        _candidate_points(facts, config)
        .withColumn("_osm_position_rank", F.row_number().over(position))
        .filter(F.col("_osm_position_rank") == 1)
        .drop("_osm_position_rank")
        .persist()
    )
    suppressed = _suppressed_osm_points(hydro, unique, config).persist()
    counts = _fact_counts(facts)
    unique_count, suppressed_count = unique.count(), suppressed.count()
    metrics = {f"osm_{name}": count for name, count in counts.items()}
    metrics.update(
        osm_rows_in_aoi_envelope=osm_lines.count(),
        osm_same_position_duplicates=counts["points_in_aoi"] - unique_count,
        osm_hydro_duplicates_suppressed=suppressed_count,
        osm_candidates=unique_count - suppressed_count,
    )
    return (
        unique.join(suppressed, list(POINT_KEYS), "left_anti"),
        _overlap_rejections(facts, "osm_pair", config.target_crs),
        metrics,
    )


def _fact_counts(facts: Any) -> dict[str, int]:
    from pyspark.sql import functions as F

    counts = facts.agg(
        F.count("*").alias("intersecting_pairs"),
        F.sum(F.size("_point_wkbs")).alias("points_in_aoi"),
        F.sum("_outside_points").alias("points_outside_aoi"),
        F.count_if("_has_overlap").alias("overlap_pairs"),
    ).first()
    return {name: int(value or 0) for name, value in counts.asDict().items()}


def detect_crossings(
    roads: Any,
    rivers: Any,
    basins: Any,
    config: CrossingsConfig,
    *,
    osm_waterways: Any = None,
    river_version: str | None = None,
    routing_aoi_wkb: bytes | None = None,
) -> CrossingDetection:
    """Return crossing candidates, source and overlap evidence, and branch counts."""
    from pyspark.sql import functions as F

    sources = tuple(
        prepare_source(frame, *keys, config.target_crs).persist()
        for frame, keys in zip((roads, rivers, basins), INPUT_KEYS, strict=True)
    )
    road_source, river_source, basin_source = sources
    aoi = basin_area(basin_source, routing_aoi_wkb).persist()
    road_lines = _in_aoi_envelope(source_geometry(road_source, "_road_geom"), "_road_geom", aoi)
    river_lines = _in_aoi_envelope(source_geometry(river_source, "_river_geom"), "_river_geom", aoi)
    road_lines = road_lines.select(*PAIR_KEYS[:2], *ROAD_EVIDENCE, "_road_geom").persist()
    river_lines = river_lines.select(*PAIR_KEYS[2:], "_river_geom").persist()
    pairs = road_lines.join(river_lines, F.expr("ST_Intersects(_road_geom, _river_geom)")).select(
        "*", *(F.lit(None).cast("string").alias(key) for key in OSM_KEYS)
    )
    facts = _point_and_overlap_facts(pairs, aoi).persist()
    hydro = _candidate_points(facts, config)
    candidates = hydro
    rejected = _overlap_rejections(facts, "pair", config.target_crs)
    input_keys = INPUT_KEYS
    osm_metrics: dict[str, int] = {}
    if config.include_osm_waterways:
        if osm_waterways is None:
            raise ValueError("OSM waterways enabled without a pinned input frame")
        if river_version is None:
            river_version = river_source.agg(F.min("river_version")).first()[0]
        osm_source = prepare_source(osm_waterways, *OSM_INPUT_KEYS, config.target_crs).persist()
        sources = (*sources, osm_source)
        input_keys = (*input_keys, OSM_INPUT_KEYS)
        hydro = hydro.persist()
        osm_points, osm_rejected, osm_metrics = _osm_candidates(
            road_lines, osm_source, hydro, aoi, river_version, config,
            include_unknown=routing_aoi_wkb is not None,
        )
        candidates = hydro.unionByName(osm_points)
        rejected = rejected.unionByName(osm_rejected)
        osm_metrics.update(osm_rows=osm_waterways.count(), hydro_candidates=hydro.count())

    for source, (kind, _, _) in zip(sources, input_keys, strict=True):
        rejected = rejected.unionByName(
            source.filter(F.col("rejection_reason").isNotNull()).withColumn(
                "record_kind", F.lit(kind)
            ),
            allowMissingColumns=True,
        )
    rejected = rejected.withColumn(
        "geometry_processing_version", F.lit(config.geometry_processing_version)
    ).distinct()

    road_rows, river_rows = roads.count(), rivers.count()
    pruned_road_rows, pruned_river_rows = road_lines.count(), river_lines.count()
    metrics = {**_fact_counts(facts), **osm_metrics}
    metrics.update(
        road_rows=road_rows,
        river_rows=river_rows,
        road_rows_in_aoi_envelope=pruned_road_rows,
        river_rows_in_aoi_envelope=pruned_river_rows,
        pairs_before_pruning=road_rows * river_rows,
        pairs_after_envelope_pruning=pruned_road_rows * pruned_river_rows,
    )
    return CrossingDetection(candidates, rejected, metrics)
