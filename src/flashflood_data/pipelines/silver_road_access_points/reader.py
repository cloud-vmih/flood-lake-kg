"""Read pinned source rows and preserve original point placement and lineage."""

from __future__ import annotations

import json
from collections.abc import Iterable
from dataclasses import dataclass
from functools import lru_cache
from hashlib import sha256

import numpy as np
from pyiceberg.expressions import And, EqualTo, In
from pyiceberg.io.pyarrow import ArrowScan
from pyproj import Transformer
from shapely import from_wkb
from shapely import transform as transform_array
from shapely.geometry import Point, shape
from shapely.ops import transform

from flashflood_data.shared.spark.models import PinnedSnapshot

ROAD_EDGES = "silver.dim_road_edge"
ROAD_NODES = "silver.dim_road_node"
FACILITIES = "silver.dim_facility"
FACILITY_BASIN = "silver.facility_basin"
SETTLEMENTS = "silver.dim_settlement"
OSM = "bronze.osm_feature_raw"
SETTLEMENT_TAGS = frozenset({"hamlet", "village", "town", "city"})
WGS84 = "EPSG:4326"


@dataclass(frozen=True)
class AccessPoint:
    point_type: str
    source_feature_id: str
    source_version: str
    point: Point
    position_method: str
    source_object_id: str | None = None
    destination_group: str | None = None
    facility_type: str | None = None
    layer: str | None = None
    road_edge_id: str | None = None
    entrance: Point | None = None
    entry_reference: str | None = None
    is_verified_evacuation_site: bool = False
    surveyed: bool = True
    name: str | None = None
    anchor_fraction: float | None = None
    settlement_id: str | None = None
    settlement_version: str | None = None
    facility_id: str | None = None
    facility_version: str | None = None

    @property
    def access_point_id(self) -> str:
        return sha256(f"{self.point_type}\0{self.source_feature_id}".encode()).hexdigest()


@lru_cache(maxsize=16)
def _transformer(source_crs: str, target_crs: str):
    return Transformer.from_crs(source_crs, target_crs, always_xy=True)


def project(geometry, source_crs: str, target_crs: str):
    if source_crs == target_crs:
        return geometry
    transformer = _transformer(source_crs, target_crs)
    return transform(transformer.transform, geometry)


def project_geometries(geometries, source_crs: str, target_crs: str):
    if source_crs == target_crs:
        return geometries
    transformer = _transformer(source_crs, target_crs)
    return transform_array(
        geometries, lambda xy: np.column_stack(transformer.transform(xy[:, 0], xy[:, 1]))
    )


def _row_geometry(row: dict):
    return project(from_wkb(row["geometry_wkb"]), row["crs"], WGS84)


def _point(geometry) -> tuple[Point, str]:
    if geometry.is_empty or not geometry.is_valid:
        raise ValueError("access source geometry must be valid and nonempty")
    if isinstance(geometry, Point):
        return geometry, "source_point"
    return geometry.representative_point(), "representative_point"


def settlement_points(rows: Iterable[dict]) -> Iterable[AccessPoint]:
    for row in rows:
        tags = json.loads(row["tags_json"])
        if tags.get("place") not in SETTLEMENT_TAGS or not row["geometry_wkb"]:
            continue
        point, method = _point(_row_geometry(row))
        yield AccessPoint(
            "settlement", f"{row['osm_type']}/{row['osm_id']}", row["parser_version"], point,
            method, row["object_id"], layer=tags.get("layer"), name=tags.get("name"),
        )


def facility_points(rows: Iterable[dict]) -> Iterable[AccessPoint]:
    for row in rows:
        point, method = _point(_row_geometry(row))
        facility_type = row["facility_type"]
        yield AccessPoint(
            "facility", row["facility_id"], row["facility_version"], point, method,
            row["source_object_id"], facility_type, facility_type, name=row.get("name"),
            facility_id=row["facility_id"], facility_version=row["facility_version"],
        )


def catalog_settlement_points(rows: Iterable[dict]) -> Iterable[AccessPoint]:
    for row in rows:
        yield AccessPoint(
            "settlement", row["settlement_id"], row["settlement_version"],
            _row_geometry(row), "settlement_catalog", row["source_object_id"], name=row.get("name"),
            settlement_id=row["settlement_id"], settlement_version=row["settlement_version"],
        )


def _point_coordinates(value: dict) -> Point:
    geometry = shape(value)
    if not isinstance(geometry, Point) or geometry.is_empty or not geometry.is_valid:
        raise ValueError("reviewed access points and entrances must be valid GeoJSON Points")
    if not (-180 <= geometry.x <= 180 and -90 <= geometry.y <= 90):
        raise ValueError("reviewed access points must be WGS84 longitude and latitude")
    return geometry


def reviewed_points(payload: bytes, version: str) -> Iterable[AccessPoint]:
    document = json.loads(payload)
    if document.get("type") != "FeatureCollection" or "crs" in document:
        raise ValueError("reviewed access points must be a WGS84 GeoJSON FeatureCollection")
    for feature in document["features"]:
        props = feature["properties"]
        point_type = props.get("point_type")
        feature_id = feature.get("id")
        if point_type not in {"facility", "external_gateway"} or feature_id in {None, ""}:
            raise ValueError("reviewed features require an ID and facility or external_gateway type")
        point = _point_coordinates(feature["geometry"])
        entrance = _point_coordinates(props["entrance"]) if props.get("entrance") else None
        facility_type = props.get("facility_type")
        edge_id = props.get("road_edge_id")
        surveyed = props.get("surveyed") is True
        if point_type == "external_gateway" and surveyed and not (edge_id and props.get("entry_reference")):
            raise ValueError("a surveyed external gateway requires a road edge and evidence reference")
        yield AccessPoint(
            point_type=point_type, source_feature_id=f"reviewed/{feature_id}",
            source_version=version, point=point, position_method="reviewed_point",
            destination_group=facility_type if point_type == "facility" else "external_gateway",
            facility_type=facility_type if point_type == "facility" else None,
            layer=props.get("layer"), road_edge_id=edge_id, entrance=entrance,
            entry_reference=props.get("entry_reference"),
            is_verified_evacuation_site=point_type == "facility" and props.get("verified_evacuation") is True,
            surveyed=point_type != "external_gateway" or surveyed, name=props.get("name"),
        )


def boundary_gateways(
    edges: Iterable[dict], nodes: Iterable[dict], scope, scope_version: str,
) -> Iterable[AccessPoint]:
    outside = outside_nodes(nodes, scope)
    anchors = {}
    for edge in edges:
        remember_boundary_anchors(outside, anchors, edge)
    yield from edge_gateways(outside, anchors, scope_version)


def outside_nodes(nodes: Iterable[dict], scope) -> dict:
    from shapely.prepared import prep

    scope = prep(scope)
    outside = {}
    for node in nodes:
        point = _row_geometry(node)
        if not scope.contains(point):
            outside[node["road_node_id"]] = (point, node["source_object_id"])
    return outside


def remember_boundary_anchors(outside: dict, anchors: dict, edge: dict) -> None:
    for node_id, fraction in ((edge["from_node_id"], 0.0), (edge["to_node_id"], 1.0)):
        if node_id in outside:
            anchor = (edge["road_edge_id"], fraction)
            previous = anchors.get(node_id)
            if previous is None or anchor < previous:
                anchors[node_id] = anchor


def edge_gateways(outside: dict, anchors: dict, scope_version: str) -> Iterable[AccessPoint]:
    for node_id, (edge_id, fraction) in anchors.items():
        point, source_object_id = outside[node_id]
        yield AccessPoint(
            "external_gateway", f"boundary/{node_id}", scope_version, point,
            "scope_boundary_node", source_object_id, "external_gateway",
            road_edge_id=edge_id, surveyed=False, anchor_fraction=fraction,
        )


def table(catalog, name: str):
    return catalog.load_table(tuple(name.split(".")))


def pinned_rows(catalog, pin: PinnedSnapshot, *, row_filter=None, selected_fields=None):
    source = table(catalog, pin.table)
    if source.snapshot_by_id(pin.snapshot_id) is None:
        raise ValueError(f"pinned snapshot {pin.snapshot_id} is unavailable for {pin.table}")
    options = {"snapshot_id": pin.snapshot_id}
    if row_filter is not None:
        options["row_filter"] = row_filter
    if selected_fields is not None:
        options["selected_fields"] = selected_fields
    return source.scan(**options)


def scan_batches(scan, *, batch_size: int = 4096):
    """Read a single Iceberg file at a time, then bound the Python-side batch."""
    reader = ArrowScan(scan.table_metadata, scan.io, scan.projection(), scan.row_filter,
                       scan.case_sensitive)
    for task in scan.plan_files():
        for batch in reader.to_record_batches((task,)):
            for offset in range(0, batch.num_rows, batch_size):
                yield batch.slice(offset, batch_size)


class NoAuditedBuildError(ValueError):
    """No successful build has retained all requested pinned datasets."""


def latest_audited_build(catalog, job_name: str, required: set[tuple[str, str]], *, road_version=None, basin_version=None):
    """Resolve only snapshots cited by successful Meta records and inspectable in Iceberg."""
    run_table = table(catalog, "meta.pipeline_runs")
    run_rows = run_table.scan(
        row_filter=And(
            EqualTo("job_name", job_name), In("status", ("succeeded", "succeeded_with_warning")),
        ),
    ).to_arrow().to_pylist()
    for run in sorted(
        run_rows, key=lambda row: (row["published_at"] or row["started_at"], row["pipeline_run_id"]),
        reverse=True,
    ):
        metrics = json.loads(run["metrics_json"] or "{}")
        metadata = metrics.get("build_metadata", {})
        if road_version is not None and metadata.get("road_version") != road_version:
            continue
        if basin_version is not None and metadata.get("basin_version") != basin_version:
            continue
        references = table(catalog, "meta.table_snapshot_ref").scan(
            row_filter=And(
                EqualTo("pipeline_run_id", run["pipeline_run_id"]),
                In("quality_status", ("passed", "warning")),
            ),
        ).to_arrow().to_pylist()
        outputs = metrics.get("output_snapshots", {})
        pinned = {}
        for ref in references:
            name = ref["table_name"]
            if (name, ref["role"]) not in required:
                continue
            snapshot_id = ref["iceberg_snapshot_id"]
            if ref["role"] == "output" and outputs.get(name) != snapshot_id:
                continue
            if table(catalog, name).snapshot_by_id(snapshot_id) is not None:
                pinned[(name, ref["role"])] = PinnedSnapshot(name, snapshot_id)
        if required.issubset(pinned):
            return run, metadata, pinned
    raise NoAuditedBuildError(f"no successful {job_name} build supplies the required pinned datasets")


def graph_sources(catalog, *, road_version=None):
    run, metadata, pins = latest_audited_build(
        catalog, "silver_road_network",
        {(ROAD_EDGES, "output"), (ROAD_NODES, "output"), (OSM, "input")},
        road_version=road_version,
    )
    version = metadata.get("road_version")
    if not version:
        raise ValueError("Road build audit is missing road_version")
    object_ids = {
        row["input_object_id"]
        for row in table(catalog, "meta.lineage_edges").scan(
            row_filter=And(
                EqualTo("pipeline_run_id", run["pipeline_run_id"]),
                EqualTo("input_kind", "raw_object"),
            ),
            selected_fields=("input_object_id",),
        ).to_arrow().to_pylist()
    }
    # Road lineage can include additional auxiliary inputs. An edge names the actual OSM object.
    rows = pinned_rows(
        catalog, pins[(ROAD_EDGES, "output")], row_filter=EqualTo("road_version", version),
        selected_fields=("source_object_id",),
    ).to_arrow().column("source_object_id").unique().to_pylist()
    if len(rows) != 1 or rows[0] not in object_ids:
        raise ValueError("pinned Road graph must have one audited OSM source object")
    return metadata, rows[0], {
        "edges": pins[(ROAD_EDGES, "output")], "nodes": pins[(ROAD_NODES, "output")],
        "osm": pins[(OSM, "input")],
    }


def osm_rows(catalog, pin: PinnedSnapshot, object_id: str):
    scan = pinned_rows(
        catalog, pin, row_filter=And(
            EqualTo("object_id", object_id), In("quality_status", ("passed", "warning")),
        ),
        selected_fields=("object_id", "osm_type", "osm_id", "crs", "geometry_wkb", "tags_json", "parser_version"),
    )
    for batch in scan.to_arrow_batch_reader():
        yield from batch.to_pylist()


def supplemental_points(payload: bytes, version: str) -> Iterable[AccessPoint]:
    """Import named candidate places. This channel cannot verify a site or force an edge."""
    document = json.loads(payload)
    if document.get("type") != "FeatureCollection" or "crs" in document:
        raise ValueError("expected WGS84 supplemental point collection")
    seen = set()
    for feature in document["features"]:
        props = feature["properties"]
        key = feature["id"]
        name = (props.get("name") or "").strip()
        kind = props["point_type"]
        category = props.get("facility_type")
        valid = (
            (kind == "settlement" and key.startswith("geonames/") and not category)
            or (kind == "facility" and key.startswith("osm/") and category in {
                "healthcare", "shelter", "education", "civic_support",
            })
        )
        if (not valid or not name or key in seen or not props.get("evidence")
                or props.get("verified_evacuation") or props.get("road_edge_id")):
            raise ValueError(f"invalid or duplicate supplemental point {key}")
        seen.add(key)
        yield AccessPoint(
            kind, key, version, _point_coordinates(feature["geometry"]), "catalog_candidate",
            destination_group=category, facility_type=category, name=name,
            entry_reference=f"{key} {props['evidence']}",
        )


def unique_supplements(existing, candidates, scope):
    """Preserve the original source when two records likely denote the same place."""
    import unicodedata
    from collections import defaultdict

    def name_key(name):
        plain = unicodedata.normalize("NFD", (name or "").casefold().replace("đ", "d"))
        return "".join(c for c in plain if c.isalnum())

    known = defaultdict(list)

    def register(item, check):
        key = item.facility_type or item.point_type
        point = project(item.point, WGS84, "EPSG:32648")
        name = name_key(item.name)
        x, y = int(point.x // 500), int(point.y // 500)
        if check:
            nearby = (record for i in range(x-1,x+2) for j in range(y-1,y+2)
                      for record in known.get((key,i,j), ()))
            for other, label in nearby:
                # Small spatial tolerance for duplicates with no name or spelling differences.
                if point.distance(other) <= (500 if label == name else 30):
                    return False
        known[key,x,y].append((point, name))
        return True

    for item in existing:
        if item.point_type != "external_gateway":
            register(item, False)
    for item in sorted(candidates, key=lambda p: p.source_feature_id):
        if scope.covers(item.point) and register(item, True):
            yield item
