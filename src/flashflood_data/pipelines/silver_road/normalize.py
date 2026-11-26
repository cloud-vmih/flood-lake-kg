"""Normalize Bronze OSM ways and keep complete line parts that touch the basin AOI."""

from __future__ import annotations

import math
import re
from dataclasses import astuple, dataclass
from typing import Any

from shapely import from_wkb
from shapely.errors import GEOSException
from shapely.geometry import LineString

from flashflood_data.pipelines.silver_road.config import RoadNetworkConfig

_TRUE = frozenset(("yes", "true", "1"))
_FALSE = frozenset(("no", "false", "0"))
_BRIDGES = frozenset(
    (
        "aqueduct",
        "boardwalk",
        "cantilever",
        "covered",
        "low_water_crossing",
        "movable",
        "trestle",
        "viaduct",
    )
)
_TUNNELS = frozenset(("building_passage", "culvert", "avalanche_protector", "passage"))
_FORDS = frozenset(("stepping_stones",))
_LAYER = re.compile(r"[+-]?[0-9]{1,3}")
_DATASET = "silver.dim_road_edge"


@dataclass(frozen=True)
class NormalizedRoads:
    accepted: Any
    rejected: Any


@dataclass(frozen=True)
class _WayTags:
    highway_class: str | None
    surface: str | None
    oneway: bool | None
    reverse: bool
    bridge: bool | None
    tunnel: bool | None
    ford: bool | None
    osm_layer: str | None
    grade_key: str
    grade_ambiguous: bool


def _normalized_tag(tags: dict[str, str | None], name: str) -> str | None:
    value = tags.get(name)
    return value.strip().lower() or None if value is not None else None


def _flag(value: str | None, known_types: frozenset[str]) -> bool | None:
    if value in _TRUE or value in known_types:
        return True
    if value in _FALSE:
        return False
    return None


def _parse_way_tags(tags: dict[str, str | None], osm_way_id: int | None) -> _WayTags:
    raw_direction = _normalized_tag(tags, "oneway")
    if raw_direction is None:
        oneway = _normalized_tag(tags, "junction") == "roundabout"
    elif raw_direction == "-1":
        oneway = True
    else:
        oneway = _flag(raw_direction, frozenset())

    raw_bridge = _normalized_tag(tags, "bridge")
    raw_tunnel = _normalized_tag(tags, "tunnel")
    raw_ford = _normalized_tag(tags, "ford")
    raw_layer = _normalized_tag(tags, "layer")
    bridge = _flag(raw_bridge, _BRIDGES)
    tunnel = _flag(raw_tunnel, _TUNNELS)
    ford = _flag(raw_ford, _FORDS)
    layer = int(raw_layer) if raw_layer is not None and _LAYER.fullmatch(raw_layer) else None
    grade_ambiguous = (
        (raw_bridge is not None and bridge is None)
        or (raw_tunnel is not None and tunnel is None)
        or (raw_ford is not None and ford is None)
        or (raw_layer is not None and layer is None)
        or bool(bridge and tunnel)
        or bool(bridge and ford)
        or (layer is not None and (bool(bridge and layer < 0) or bool(tunnel and layer > 0)))
    )
    if grade_ambiguous:
        grade = f"unknown:{osm_way_id}"
    elif bridge:
        grade = f"bridge:{layer}"
    elif tunnel:
        grade = f"tunnel:{layer}"
    else:
        grade = f"surface:{layer or 0}"

    return _WayTags(
        highway_class=_normalized_tag(tags, "highway"),
        surface=_normalized_tag(tags, "surface"),
        oneway=oneway,
        reverse=raw_direction == "-1",
        bridge=bridge,
        tunnel=tunnel,
        ford=ford,
        osm_layer=str(layer) if layer is not None else None,
        grade_key=grade,
        grade_ambiguous=grade_ambiguous,
    )


def _canonical_coordinate(value: float, precision: int) -> float:
    rounded = round(value, precision)
    # OSM's source coordinates are decimal. Correct binary floating-point noise
    # around that lattice without ever snapping a nearby represented point.
    if abs(value - rounded) <= 8 * math.ulp(value):
        return rounded or 0.0
    return value


def _normalize_geometry(
    wkb: bytes | None, crs: str | None, reverse: bool, precision: int
) -> tuple[list[bytes], str | None]:
    if not wkb:
        return [], "road_osm_geometry_valid"
    if not crs or crs.strip().upper() != "EPSG:4326":
        return [], "road_osm_crs_supported"
    try:
        geometry = from_wkb(bytes(wkb))
        if geometry.is_empty or not geometry.is_valid:
            return [], "road_osm_geometry_valid"
        if geometry.geom_type == "LineString":
            lines = [geometry]
        elif geometry.geom_type == "MultiLineString":
            lines = list(geometry.geoms)
        else:
            return [], "road_osm_geometry_valid"

        if reverse:
            lines.reverse()
        result = []
        for line in lines:
            coordinates = []
            for lon, lat, *_ in line.coords:
                if not (
                    math.isfinite(lon)
                    and math.isfinite(lat)
                    and -180 <= lon <= 180
                    and -90 <= lat <= 90
                ):
                    return [], "road_osm_geometry_valid"
                point = (
                    _canonical_coordinate(lon, precision),
                    _canonical_coordinate(lat, precision),
                )
                if not coordinates or point != coordinates[-1]:
                    coordinates.append(point)
            if len(coordinates) < 2:
                return [], "road_osm_geometry_valid"
            if reverse:
                coordinates.reverse()
            result.append(LineString(coordinates).wkb)
        return result, None
    except (GEOSException, TypeError, ValueError):
        return [], "road_osm_geometry_valid"


def normalize_roads(osm: Any, basins: Any, config: RoadNetworkConfig) -> NormalizedRoads:
    """Return full WGS84 line parts in scope and source-specific quarantine evidence."""
    from pyspark.sql import functions as F

    tag_schema = (
        "struct<highway_class:string,surface:string,oneway:boolean,reverse:boolean,"
        "bridge:boolean,tunnel:boolean,ford:boolean,osm_layer:string,grade_key:string,"
        "grade_ambiguous:boolean>"
    )
    parse_tags = F.udf(lambda tags, way_id: astuple(_parse_way_tags(tags, way_id)), tag_schema)
    normalize_geometry = F.udf(_normalize_geometry, "struct<parts:array<binary>,error:string>")
    way_id = F.expr("CASE WHEN osm_id RLIKE '^[0-9]+$' THEN try_cast(osm_id AS BIGINT) END")
    tags = F.from_json("tags_json", "map<string,string>")
    highway_class = F.lower(F.trim(tags.getItem("highway")))
    ways = osm.filter(
        (F.col("osm_type") == "way") & F.col("quality_status").isin("passed", "warning")
    ).filter(highway_class.isin(*config.highway_classes, *config.local_evidence_classes))
    ways = ways.select(
        F.col("object_id").alias("source_object_id"),
        F.col("osm_id").cast("string").alias("raw_osm_id"),
        way_id.alias("osm_way_id"),
        "tags_json",
        "geometry_wkb",
        "crs",
        "quality_status",
        parse_tags(tags, way_id).alias("_tags"),
    )
    has_crossing_evidence = (
        F.coalesce(F.col("_tags.bridge"), F.lit(False))
        | F.coalesce(F.col("_tags.ford"), F.lit(False))
        | F.coalesce(F.col("_tags.tunnel"), F.lit(False))
    )
    ways = (
        ways.filter(
            F.col("_tags.highway_class").isin(*config.highway_classes) | has_crossing_evidence
        )
        .withColumn(
            "source_record_key",
            F.concat_ws("|", "source_object_id", F.lit("way"), "raw_osm_id"),
        )
        .withColumn(
            "_geometry",
            normalize_geometry(
                "geometry_wkb", "crs", F.col("_tags.reverse"), F.lit(config.coordinate_precision)
            ),
        )
    )
    missing_identity = (
        F.col("source_object_id").isNull()
        | (F.trim("source_object_id") == "")
        | F.col("osm_way_id").isNull()
        | (F.col("osm_way_id") <= 0)
    )
    reasons = F.array_compact(
        F.array(
            F.when(missing_identity, F.lit("road_osm_way_identity_valid")),
            F.when(F.col("_tags.oneway").isNull(), F.lit("road_osm_oneway_supported")),
            F.col("_geometry.error"),
        )
    )
    annotated = ways.withColumn("_dq_rule_ids", reasons)
    rejected = annotated.filter(F.size("_dq_rule_ids") > 0).select(
        "source_object_id",
        "source_record_key",
        "raw_osm_id",
        "osm_way_id",
        "tags_json",
        "geometry_wkb",
        "crs",
        "quality_status",
        "_dq_rule_ids",
        F.col("source_record_key").alias("_dq_source_record_key"),
        F.sha2(
            F.concat_ws(
                "\u001f",
                F.lit(_DATASET),
                "source_record_key",
                F.array_join(F.array_sort("_dq_rule_ids"), ","),
            ),
            256,
        ).alias("_dq_rejection_id"),
    )
    line_parts = annotated.filter(F.size("_dq_rule_ids") == 0).select(
        "source_object_id",
        "source_record_key",
        "osm_way_id",
        F.posexplode("_geometry.parts").alias("part_index", "geometry_wkb"),
        "_tags.highway_class",
        "_tags.surface",
        "_tags.oneway",
        "_tags.bridge",
        "_tags.tunnel",
        "_tags.ford",
        "_tags.osm_layer",
        "_tags.grade_key",
        F.col("_tags.grade_ambiguous").alias("_grade_ambiguous"),
    )
    way_keys = ["source_object_id", "osm_way_id"]
    lines = line_parts.withColumn("_line", F.expr("ST_GeomFromWKB(geometry_wkb)"))
    basin_geometries = basins.select(F.expr("ST_GeomFromWKB(geometry_wkb)").alias("_basin"))
    intersecting = (
        lines.join(basin_geometries, F.expr("ST_Intersects(_line, _basin)"))
        .select(*way_keys)
        .distinct()
    )
    accepted = line_parts.join(intersecting, way_keys, "left_semi")
    return NormalizedRoads(accepted=accepted, rejected=rejected)
