"""Build and pin an independent, versioned routing study area."""

import json
import re
from collections.abc import Iterable
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path

import pyarrow.parquet as pq
from pyproj import CRS
from shapely import from_wkb, normalize, to_wkb
from shapely.geometry.base import BaseGeometry
from shapely.ops import unary_union

ROUTING_CRS = "EPSG:4326"
ROUTING_OSM_PARSER_VERSION = "v3-routing-inputs"
_VERSION = re.compile(r"routing-[0-9a-f]{64}")


@dataclass(frozen=True)
class RoutingAoi:
    version: str
    geometry: BaseGeometry


def routing_osm_parser_version(version: str) -> str:
    return f"{ROUTING_OSM_PARSER_VERSION}|road_aoi:{version}"


def _geometry_version(geometry: BaseGeometry) -> str:
    wkb = to_wkb(normalize(geometry), byte_order=1)
    payload = ROUTING_CRS.encode() + b"\0" + wkb
    return f"routing-{sha256(payload).hexdigest()}"


def build_routing_geometry(
    core: BaseGeometry,
    vietnam: BaseGeometry,
    *,
    buffer_km: float,
    additions: Iterable[BaseGeometry] = (),
    measurement_crs: str = "EPSG:32648",
) -> BaseGeometry:
    """Buffer the communes, approved destinations and detour corridors within Vietnam."""
    import geopandas as gpd

    from flashflood_data.pipelines.study_area.diagnostics import canonical_polygon

    seeds = gpd.GeoSeries([core, *additions], crs=ROUTING_CRS).to_crs(measurement_crs)
    buffered = unary_union(seeds.buffer(buffer_km * 1_000))
    geographic = gpd.GeoSeries([buffered], crs=measurement_crs).to_crs(ROUTING_CRS).iloc[0]
    return canonical_polygon(geographic.intersection(vietnam))


def build_routing_aoi(root: Path | None = None) -> str:
    """Build routing scope from the existing administrative inputs."""
    import geopandas as gpd

    from flashflood_data.core.config import load_study_area
    from flashflood_data.core.paths import ProjectPaths

    paths = ProjectPaths.discover(root)
    config = load_study_area(paths.root / "config" / "study_area.yaml")
    aoi_dir = paths.harmonized / "aoi"
    core_path = aoi_dir / "core_aoi.geoparquet"
    vietnam_path = paths.harmonized / "admin" / "vietnam_boundary.geoparquet"
    missing = [
        str(path.relative_to(paths.root))
        for path in (core_path, vietnam_path)
        if not path.is_file()
    ]
    if missing:
        raise FileNotFoundError(
            f"Missing administrative inputs: {', '.join(missing)}. Run make lakehouse-aoi first."
        )

    def read_layer(path: Path):
        if path.suffix in {".geoparquet", ".parquet"}:
            layer = gpd.read_parquet(path)
        else:
            layer = gpd.read_file(path)
        if (
            layer.empty
            or layer.crs is None
            or not layer.geometry.is_valid.all()
            or layer.geometry.is_empty.any()
        ):
            raise ValueError(f"routing AOI input has no valid geometry or CRS: {path}")
        return layer.to_crs(ROUTING_CRS)

    additions = []
    for path in config.routing_aoi_layers:
        if path.is_absolute() or ".." in path.parts:
            raise ValueError("routing AOI input paths must be repository-relative")
        additions.extend(read_layer(paths.root / path).geometry)
    geometry = build_routing_geometry(
        read_layer(core_path).geometry.union_all(),
        read_layer(vietnam_path).geometry.union_all(),
        buffer_km=config.routing_buffer_km,
        additions=additions,
        measurement_crs=config.processing_crs,
    )
    return write_routing_aoi(aoi_dir, geometry)


def write_routing_aoi(aoi_dir: Path, geometry: BaseGeometry) -> str:
    """Install immutable, content-addressed geometry and atomically update the current pin."""
    import geopandas as gpd

    from flashflood_data.pipelines.study_area.diagnostics import canonical_polygon
    from flashflood_data.storage.atomic import atomic_target

    geometry = canonical_polygon(geometry)
    layer = gpd.GeoDataFrame({"aoi": ["routing"]}, geometry=[geometry], crs=ROUTING_CRS)
    version = _geometry_version(geometry)
    archive = aoi_dir / "routing" / f"{version}.geoparquet"
    archive.parent.mkdir(parents=True, exist_ok=True)
    if not archive.exists():
        with atomic_target(archive) as temporary:
            layer.to_parquet(temporary, index=False)
            temporary.chmod(0o644)
    load_routing_aoi(aoi_dir, version=version)
    with atomic_target(aoi_dir / "routing_aoi_current") as temporary:
        temporary.write_text(version + "\n", encoding="utf-8")
        temporary.chmod(0o644)
    return version


def load_routing_aoi(aoi_dir: Path, *, version: str | None = None) -> RoutingAoi:
    """Resolve the current or an explicitly pinned routing polygon and verify its digest."""
    if version is None:
        pointer = aoi_dir / "routing_aoi_current"
        if not pointer.is_file():
            raise FileNotFoundError("Routing AOI is missing. Run make lakehouse-routing-aoi.")
        version = pointer.read_text(encoding="utf-8").strip()
    if not _VERSION.fullmatch(version):
        raise ValueError("invalid routing AOI version")
    archive = aoi_dir / "routing" / f"{version}.geoparquet"
    layer = pq.read_table(archive, columns=["geometry"], partitioning=None)
    metadata = json.loads((layer.schema.metadata or {}).get(b"geo", b"{}"))
    crs = metadata.get("columns", {}).get("geometry", {}).get("crs")
    geometry = from_wkb(layer["geometry"][0].as_py()) if layer.num_rows == 1 else None
    if (
        crs is None
        or CRS.from_json_dict(crs) != CRS.from_user_input(ROUTING_CRS)
        or geometry is None
        or not geometry.is_valid
        or geometry.geom_type not in ("Polygon", "MultiPolygon")
        or geometry.is_empty
        or version != _geometry_version(geometry)
    ):
        raise ValueError("routing AOI geometry does not match its version")
    return RoutingAoi(version, geometry)
