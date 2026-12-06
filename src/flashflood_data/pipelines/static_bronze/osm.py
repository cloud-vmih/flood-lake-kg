"""Bounded OSM PBF parsing for flood-relevant features and critical facilities."""

import json
import re
import sqlite3
from collections.abc import Iterator, Mapping
from contextlib import closing
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Lock

import geopandas as gpd
import osmium
import pyogrio
import yaml
from pyogrio import _ogr
from shapely import from_wkb, make_valid, normalize, to_wkb
from shapely.geometry import LineString
from shapely.geometry.base import BaseGeometry
from shapely.prepared import prep

_LAYERS = ("points", "lines", "multipolygons", "multilinestrings", "other_relations")
_NEGATIVE_VALUES = frozenset({"", "0", "false", "no"})
_TAG_NAME = re.compile(r"^[a-z][a-z0-9_:]*$")
_GDAL_CONFIG_LOCK = Lock()
# Pyosmium's dense ID filter uses 4 MiB bitset chunks. Limit the filter to
# at most 256 MiB, and use the database lookup for IDs beyond this range.
_MAX_DENSE_WAY_ID = (1 << 31) - 1
_CLOSED_WAY_POLYGON_KEYS = (
    "aeroway,amenity,boundary,building,craft,geological,historic,landuse,leisure,"
    "military,natural,office,place,shop,sport,tourism,water,wetland,"
    "highway=platform,public_transport=platform"
)


@dataclass(frozen=True)
class OsmAoi:
    """WGS84 exposure scope and its deterministic mapping-version component."""

    version: str
    geometry: BaseGeometry

    def __post_init__(self) -> None:
        if not self.version or self.geometry.is_empty:
            raise ValueError("OSM AOI requires a version and non-empty geometry")


@dataclass(frozen=True)
class OsmSelection:
    """Versioned tag rules; a feature is selected when any group rule matches."""

    version: str
    groups: Mapping[str, Mapping[str, tuple[str, ...]]]

    def __post_init__(self) -> None:
        if not self.version or not self.groups:
            raise ValueError("OSM selection requires a version and at least one group")
        for group, rules in self.groups.items():
            if not group or not rules:
                raise ValueError("OSM selection group cannot be empty")
            for key, values in rules.items():
                if not _TAG_NAME.fullmatch(key) or not values or any(not value for value in values):
                    raise ValueError(f"invalid OSM tag rule in group {group}")

    def matching_groups(self, tags: Mapping[str, str]) -> tuple[str, ...]:
        """Return deterministic group names whose tag rules match the feature."""
        matched = []
        for group, rules in self.groups.items():
            if any(_tag_matches(tags.get(key), values) for key, values in rules.items()):
                matched.append(group)
        return tuple(matched)

    def merged_rules(self) -> dict[str, tuple[str, ...]]:
        """Merge repeated keys across groups for one GDAL attribute filter."""
        merged: dict[str, set[str]] = {}
        for rules in self.groups.values():
            for key, values in rules.items():
                merged.setdefault(key, set()).update(values)
        return {
            key: ("*",) if "*" in values else tuple(sorted(values))
            for key, values in sorted(merged.items())
        }


def _tag_matches(value: str | None, accepted: tuple[str, ...]) -> bool:
    if value is None:
        return False
    parts = {part.strip() for part in str(value).split(";") if part.strip()}
    if "*" in accepted:
        return any(part.lower() not in _NEGATIVE_VALUES for part in parts)
    return bool(parts.intersection(accepted))


def load_osm_selection(path: Path) -> OsmSelection:
    """Load and validate the reviewable flood-relevant OSM tag policy."""
    document = yaml.safe_load(path.read_text(encoding="utf-8"))
    if not isinstance(document, dict) or not isinstance(document.get("groups"), dict):
        raise TypeError("invalid OSM selection document")
    groups: dict[str, dict[str, tuple[str, ...]]] = {}
    for group, rules in document["groups"].items():
        if not isinstance(rules, dict):
            raise TypeError("OSM selection group must contain tag rules")
        if any(not isinstance(values, list) for values in rules.values()):
            raise TypeError("OSM tag rule values must be lists")
        groups[str(group)] = {
            str(key): tuple(str(value) for value in values) for key, values in rules.items()
        }
    return OsmSelection(version=str(document.get("version", "")), groups=groups)


def load_osm_aoi(path: Path) -> OsmAoi:
    """Load the exposure AOI as WGS84 and fingerprint its normalized geometry."""
    if not path.is_file():
        raise FileNotFoundError(f"OSM exposure AOI does not exist: {path}")
    frame = gpd.read_parquet(path, columns=["geometry"])
    if frame.empty or frame.crs is None:
        raise ValueError("OSM exposure AOI requires geometry and a declared CRS")
    geometry = frame.to_crs("EPSG:4326").geometry.union_all()
    if geometry.is_empty or not geometry.is_valid:
        raise ValueError("OSM exposure AOI geometry must be non-empty and valid")
    canonical = normalize(geometry)
    digest = sha256(to_wkb(canonical, byte_order=1, include_srid=False)).hexdigest()[:16]
    return OsmAoi(version=f"exposure-{digest}", geometry=geometry)


def _sql_filter(selection: OsmSelection) -> str:
    clauses = []
    for key, values in selection.merged_rules().items():
        identifier = f'"{key}"'
        if values == ("*",):
            clauses.append(
                f"({identifier} IS NOT NULL AND {identifier} NOT IN ('no','false','0',''))"
            )
        else:
            encoded = ",".join("'" + value.replace("'", "''") + "'" for value in values)
            clauses.append(f"{identifier} IN ({encoded})")
    return " OR ".join(clauses)


def _ogr_config(selection: OsmSelection) -> str:
    attributes = ",".join(selection.merged_rules())
    sections = []
    for layer in _LAYERS:
        sections.append(
            f"""[{layer}]
osm_id=yes
osm_version=no
osm_timestamp=no
osm_uid=no
osm_user=no
osm_changeset=no
attributes={attributes}
ignore=
all_tags=yes
"""
        )
    return f"""[general]
closed_ways_are_polygons={_CLOSED_WAY_POLYGON_KEYS}
attribute_name_laundering=no
report_all_tags=yes
tags_format=json

{"".join(sections)}"""


def _identity(layer: str, record: Mapping[str, object]) -> tuple[str, str]:
    if layer == "points":
        return "node", str(record["osm_id"])
    if layer == "lines":
        return "way", str(record["osm_id"])
    if layer == "multipolygons" and record.get("osm_way_id") is not None:
        return "way", str(record["osm_way_id"])
    return "relation", str(record["osm_id"])


def _bronze_row(
    layer: str,
    record: Mapping[str, object],
    *,
    geometry_name: str,
    crs: str,
    object_id: str,
    run_id: str,
    parser_version: str,
) -> dict[str, object]:
    tags = json.loads(str(record["all_tags"]))
    osm_type, osm_id = _identity(layer, record)
    raw_geometry = record.get(geometry_name)
    geometry_wkb = bytes(raw_geometry) if raw_geometry is not None else None
    bbox = None
    warnings: list[str] = []
    if geometry_wkb:
        geometry = from_wkb(geometry_wkb)
        if not geometry.is_empty and not geometry.is_valid:
            repaired = make_valid(geometry)
            if not repaired.is_empty and repaired.is_valid:
                geometry = repaired
                geometry_wkb = to_wkb(geometry)
                warnings.append("geometry_repaired")
        if not geometry.is_empty:
            bbox = list(map(float, geometry.bounds))
    row = {
        "object_id": object_id,
        "osm_type": osm_type,
        "osm_id": osm_id,
        "tags_json": json.dumps(tags, ensure_ascii=False, sort_keys=True, separators=(",", ":")),
        "geometry_wkb": geometry_wkb,
        "osm_node_refs": None,
        "crs": crs if geometry_wkb else None,
        "bbox_wgs84": bbox,
        "ingest_run_id": run_id,
        "parser_version": parser_version,
        "quality_status": "warning" if warnings else "passed",
    }
    if warnings:
        row["_dq_warning_codes"] = tuple(warnings)
    return row


def _aligned_node_refs(geometry: LineString, way: osmium.osm.Way) -> list[int] | None:
    vertices = geometry.coords
    if len(vertices) != len(way.nodes):
        return None
    refs = []
    for vertex, node in zip(vertices, way.nodes, strict=True):
        location = node.location
        if not location.valid() or vertex != (location.lon, location.lat):
            return None
        refs.append(node.ref)
    return refs


def _attach_road_node_refs(path: Path, scratch: Path, roads: sqlite3.Connection) -> None:
    smallest, largest = roads.execute("SELECT MIN(osm_id), MAX(osm_id) FROM roads").fetchone()
    if smallest is None:
        return
    if 0 < smallest <= largest <= _MAX_DENSE_WAY_ID:
        ids = (osm_id for (osm_id,) in roads.execute("SELECT DISTINCT osm_id FROM roads"))
        way_filter = osmium.filter.IdFilter(ids)
    else:
        way_filter = osmium.filter.KeyFilter("highway")

    # Node locations have a disk-backed index. Filter out unrelated ways
    # before the location handler resolves their references.
    locations = osmium.index.create_map(f"sparse_file_array,{scratch / 'node-locations'}")
    location_handler = osmium.NodeLocationsForWays(locations)
    location_handler.ignore_errors()
    ways = (
        osmium.FileProcessor(path, osmium.osm.NODE | osmium.osm.WAY)
        .with_filter(way_filter.enable_for(osmium.osm.WAY))
        .with_filter(location_handler)
        .with_filter(osmium.filter.EntityFilter(osmium.osm.WAY))
    )
    for way in ways:
        candidates = roads.execute(
            "SELECT rowid, geometry_wkb, pbf_seen FROM roads WHERE osm_id = ? LIMIT 2",
            (way.id,),
        ).fetchall()
        # Duplicate IDs are ambiguous even if their coordinate sequences match.
        if len(candidates) != 1:
            continue
        row_id, geometry_wkb, pbf_seen = candidates[0]
        refs = None if pbf_seen else _aligned_node_refs(from_wkb(geometry_wkb), way)
        roads.execute(
            "UPDATE roads SET pbf_seen = 1, node_refs = ? WHERE rowid = ?",
            (json.dumps(refs) if refs is not None else None, row_id),
        )


def iter_osm_batches(
    path: Path,
    *,
    object_id: str,
    run_id: str,
    parser_version: str,
    selection: OsmSelection,
    aoi: BaseGeometry,
    road_aoi: BaseGeometry | None = None,
    routing_aoi: BaseGeometry | None = None,
    batch_size: int = 5_000,
) -> Iterator[list[dict[str, object]]]:
    """Stream selected OSM features and attach PBF node IDs to matching road vertices.

    The routing AOI covers highway and stream connectors and settlement nodes.
    """
    if batch_size < 1:
        raise ValueError("OSM batch_size must be positive")
    if aoi.is_empty:
        raise ValueError("OSM Bronze parser requires a non-empty exposure AOI")
    if not path.name.lower().endswith(".osm.pbf"):
        raise ValueError("OSM Bronze parser requires an .osm.pbf object")
    sql_filter = _sql_filter(selection)
    rules = selection.merged_rules()
    highway_classes = rules.get("highway", ())
    crossing_rules = tuple(
        (key, rules[key]) for key in ("bridge", "ford", "tunnel") if key in rules
    )
    extent = aoi
    for scope in (road_aoi, routing_aoi):
        if scope is not None:
            extent = extent.envelope.union(scope.envelope)
    bbox = extent.bounds
    output: list[dict[str, object]] = []
    with (
        TemporaryDirectory(prefix="flashflood-osm-", dir=path.parent) as temporary,
        closing(sqlite3.connect(Path(temporary) / "roads.sqlite3")) as roads,
    ):
        scratch = Path(temporary)
        # The disposable spool uses a bounded SQLite page cache.
        roads.execute("PRAGMA journal_mode = OFF")
        roads.execute(
            "CREATE TABLE roads (osm_id INTEGER NOT NULL, all_tags TEXT NOT NULL, "
            "geometry_wkb BLOB NOT NULL, crs TEXT NOT NULL, pbf_seen INTEGER NOT NULL DEFAULT 0, "
            "node_refs TEXT)"
        )
        roads.execute("CREATE INDEX roads_osm_id ON roads (osm_id)")
        config_path = scratch / "osmconf.ini"
        config_path.write_text(_ogr_config(selection), encoding="utf-8")
        with _GDAL_CONFIG_LOCK:
            exposure_scope = prep(aoi)
            road_scope = prep(road_aoi) if road_aoi is not None else None
            routing_scope = prep(routing_aoi) if routing_aoi is not None else None
            previous_config = _ogr.get_gdal_config_option("OSM_CONFIG_FILE")
            previous_tmp = _ogr.get_gdal_config_option("CPL_TMPDIR")
            pyogrio.set_gdal_config_options(
                {"OSM_CONFIG_FILE": str(config_path), "CPL_TMPDIR": temporary}
            )
            try:
                available = {str(name) for name, _geometry in pyogrio.list_layers(path)}
                for layer in _LAYERS:
                    if layer not in available:
                        continue
                    with pyogrio.open_arrow(
                        path,
                        layer=layer,
                        where=sql_filter,
                        bbox=bbox,
                        batch_size=batch_size,
                        use_pyarrow=True,
                    ) as (metadata, reader):
                        geometry_name = str(metadata["geometry_name"] or "wkb_geometry")
                        crs = str(metadata["crs"] or "EPSG:4326")
                        for arrow_batch in reader:
                            for record in arrow_batch.to_pylist():
                                raw_geometry = record.get(geometry_name)
                                if raw_geometry is None:
                                    continue
                                geometry = from_wkb(bytes(raw_geometry))
                                if geometry.is_empty:
                                    continue
                                road_line = layer == "lines" and isinstance(geometry, LineString)
                                in_exposure = exposure_scope.intersects(geometry)
                                in_roads = (
                                    road_line and road_scope is not None
                                    and road_scope.intersects(geometry)
                                )
                                in_routing = (
                                    routing_scope is not None and routing_scope.intersects(geometry)
                                )
                                if not (in_exposure or in_roads or in_routing):
                                    continue
                                tags = json.loads(str(record["all_tags"]))
                                matching_groups = selection.matching_groups(tags)
                                if not matching_groups:
                                    continue
                                highway = tags.get("highway")
                                is_road = (
                                    road_line
                                    and (
                                        _tag_matches(highway, highway_classes)
                                        or (
                                            _tag_matches(highway, ("track",))
                                            and any(
                                                _tag_matches(tags.get(key), values)
                                                for key, values in crossing_rules
                                            )
                                        )
                                    )
                                    and geometry.is_valid
                                )
                                legacy_feature = in_exposure and any(
                                    group not in {"settlement", "local_road"}
                                    for group in matching_groups
                                )
                                routing_feature = in_routing and (
                                    layer == "points" and "settlement" in matching_groups
                                    or road_line and tags.get("waterway") in {"river", "stream"}
                                )
                                if not (is_road or legacy_feature or routing_feature):
                                    continue
                                if is_road and crs == "EPSG:4326":
                                    roads.execute(
                                        "INSERT INTO roads (osm_id, all_tags, geometry_wkb, crs) "
                                        "VALUES (?, ?, ?, ?)",
                                        (
                                            record["osm_id"],
                                            record["all_tags"],
                                            bytes(raw_geometry),
                                            crs,
                                        ),
                                    )
                                    continue
                                output.append(
                                    _bronze_row(
                                        layer,
                                        record,
                                        geometry_name=geometry_name,
                                        crs=crs,
                                        object_id=object_id,
                                        run_id=run_id,
                                        parser_version=parser_version,
                                    )
                                )
                                if len(output) == batch_size:
                                    yield output
                                    output = []
            finally:
                pyogrio.set_gdal_config_options(
                    {"OSM_CONFIG_FILE": previous_config, "CPL_TMPDIR": previous_tmp}
                )
        _attach_road_node_refs(path, scratch, roads)
        for osm_id, tags, wkb, crs, refs in roads.execute(
            "SELECT osm_id, all_tags, geometry_wkb, crs, node_refs FROM roads ORDER BY rowid"
        ):
            row = _bronze_row(
                "lines",
                {"osm_id": osm_id, "all_tags": tags, "geometry": wkb},
                geometry_name="geometry",
                crs=crs,
                object_id=object_id,
                run_id=run_id,
                parser_version=parser_version,
            )
            if refs is not None:
                row["osm_node_refs"] = json.loads(refs)
            output.append(row)
            if len(output) == batch_size:
                yield output
                output = []
    if output:
        yield output
