"""Read-only coverage evidence and committed AOI bundle validation."""

from __future__ import annotations

import json
from collections.abc import Collection, Mapping
from dataclasses import asdict, dataclass
from hashlib import sha256
from pathlib import Path

import geopandas as gpd
from shapely import make_valid, normalize
from shapely.geometry.base import BaseGeometry
from shapely.ops import unary_union

from flashflood_data.catalog import sha256_file
from flashflood_data.core.config import load_study_area
from flashflood_data.core.paths import ProjectPaths

AOI_NAMES = (
    "core_aoi",
    "hydrological_aoi",
    "environmental_aoi",
    "exposure_aoi",
    "vietnam_hydrological_aoi",
)
BUNDLE_MANIFEST = "aoi_bundle_manifest.json"
BUNDLE_PENDING = ".aoi_bundle_pending.json"
COVERAGE_TOLERANCE_M2 = 1.0


@dataclass(frozen=True)
class AoiCoverageReport:
    local_basin_ids: tuple[int, ...]
    missing_national_basin_ids: tuple[int, ...]
    uncovered_area_m2: float
    local_geometry_valid: bool
    national_geometry_valid: bool

    def to_document(self) -> dict[str, object]:
        return asdict(self)


def canonical_polygon(geometry: BaseGeometry) -> BaseGeometry:
    """Repair and normalize positive-area polygon components without buffering."""
    if geometry is None or geometry.is_empty:
        raise ValueError("AOI geometry is empty")
    repaired = make_valid(geometry)

    def polygons(item):
        if item.geom_type == "Polygon":
            return [item] if item.area > 0 else []
        if hasattr(item, "geoms"):
            return [polygon for part in item.geoms for polygon in polygons(part)]
        return []

    parts = polygons(repaired)
    if not parts:
        raise ValueError("AOI geometry has no positive-area polygon components")
    return normalize(unary_union(parts))


def _valid(layer: gpd.GeoDataFrame | gpd.GeoSeries) -> bool:
    geometry = layer.geometry
    return bool(
        not layer.empty
        and geometry.notna().all()
        and not geometry.is_empty.any()
        and geometry.is_valid.all()
        and geometry.geom_type.isin(("Polygon", "MultiPolygon")).all()
    )


def inspect_aoi_coverage(
    local: gpd.GeoDataFrame | gpd.GeoSeries,
    national: gpd.GeoDataFrame | gpd.GeoSeries,
    local_ids: Collection[int],
    national_ids: Collection[int],
) -> AoiCoverageReport:
    """Measure repaired polygon difference while reporting original validity."""
    if local.crs is None or national.crs is None:
        raise ValueError("AOI coverage inspection requires a CRS")
    if local.empty or national.empty:
        raise ValueError("AOI coverage inspection requires nonempty layers")
    local_valid, national_valid = _valid(local), _valid(national)

    def metric(layer):
        fixed = layer.geometry.map(canonical_polygon)
        projected = gpd.GeoSeries(fixed, crs=layer.crs).to_crs("EPSG:6933")
        return canonical_polygon(projected.map(canonical_polygon).union_all())

    difference = metric(local).difference(metric(national))
    ids = tuple(sorted({int(value) for value in local_ids}))
    return AoiCoverageReport(
        ids,
        tuple(sorted(set(ids) - {int(value) for value in national_ids})),
        float(difference.area),
        local_valid,
        national_valid,
    )


def require_aoi_coverage(report: AoiCoverageReport) -> None:
    if (
        not report.local_geometry_valid
        or not report.national_geometry_valid
        or report.missing_national_basin_ids
        or report.uncovered_area_m2 > COVERAGE_TOLERANCE_M2
    ):
        raise ValueError(f"AOI coverage failed: {report.to_document()}")


def semantic_geometry_hash(layer: gpd.GeoDataFrame) -> str:
    """A stable geometry identity independent of ring order or publication time."""
    if layer.crs is None:
        raise ValueError("AOI geometry requires a CRS")
    geometry = canonical_polygon(layer.geometry.map(canonical_polygon).union_all())
    return sha256(layer.crs.to_string().encode() + b"\0" + geometry.wkb).hexdigest()


def bundle_identity(document: Mapping[str, object]) -> str:
    payload = {key: value for key, value in document.items() if key != "bundle_id"}
    return sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def validate_aoi_bundle(aoi_dir: Path, *, allow_legacy: bool = False) -> dict[str, object]:
    """Verify the commit marker and every member; legacy is diagnostic-only."""
    if (aoi_dir / BUNDLE_PENDING).exists():
        raise ValueError("AOI bundle publication is incomplete")
    path = aoi_dir / BUNDLE_MANIFEST
    if not path.is_file():
        if allow_legacy:
            return {"status": "legacy_uncommitted", "bundle_id": None}
        raise ValueError("AOI bundle manifest is missing; rebuild AOIs before consumption")
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
        if document["schema_version"] != "aoi-bundle-v1" or document["status"] != "committed":
            raise ValueError("unsupported AOI bundle manifest")
        if document["bundle_id"] != bundle_identity(document):
            raise ValueError("AOI bundle manifest identity mismatch")
        members = document["members"]
        if set(members) != {f"{name}.geoparquet" for name in AOI_NAMES}:
            raise ValueError("AOI bundle manifest has incomplete members")
        layers = {}
        for name, evidence in members.items():
            member = aoi_dir / name
            if not member.is_file() or sha256_file(member) != evidence["checksum"]:
                raise ValueError(f"AOI bundle member checksum mismatch: {name}")
            layer = gpd.read_parquet(member)
            if layer.crs is None or not _valid(layer):
                raise ValueError(f"AOI bundle member geometry is invalid: {name}")
            if semantic_geometry_hash(layer) != evidence["geometry_hash"]:
                raise ValueError(f"AOI bundle geometry identity mismatch: {name}")
            layers[name] = layer
        report = inspect_aoi_coverage(
            layers["hydrological_aoi.geoparquet"],
            layers["vietnam_hydrological_aoi.geoparquet"],
            document["local_basin_ids"],
            document["national_basin_ids"],
        )
        require_aoi_coverage(report)
        if json.loads(json.dumps(report.to_document())) != document["coverage"]:
            raise ValueError("AOI bundle coverage evidence mismatch")
        # A concurrent publisher must not have begun after our first check.
        if (aoi_dir / BUNDLE_PENDING).exists() or json.loads(path.read_text()) != document:
            raise ValueError("AOI bundle publication is incomplete or changed during read")
    except (KeyError, TypeError, json.JSONDecodeError) as error:
        raise ValueError("malformed AOI bundle manifest") from error
    return document


def audit_aoi_coverage(
    root: Path,
    *,
    snapshot_refs: Mapping[str, object] | None = None,
) -> dict[str, object]:
    """Read local source/AOI files only; callers separately publish the returned report.

    Catalog snapshots are accepted only when explicitly read/pinned by the caller.
    They are never invented from local filesystem state or fetched implicitly.
    """
    from flashflood_data.pipelines.study_area.hydro import select_basins_with_upstream

    paths = ProjectPaths.discover(root)
    aoi_dir = paths.harmonized / "aoi"
    local_path = aoi_dir / "hydrological_aoi.geoparquet"
    national_path = aoi_dir / "vietnam_hydrological_aoi.geoparquet"
    core_path = aoi_dir / "core_aoi.geoparquet"
    admin_path = paths.harmonized / "admin" / "vietnam_boundary.geoparquet"
    config_path = paths.root / "config" / "study_area.yaml"
    for path in (local_path, national_path, core_path, admin_path, config_path):
        if not path.is_file():
            raise FileNotFoundError(f"AOI coverage audit input missing: {path}")
    config = load_study_area(config_path)
    basin_path = (
        paths.dataset
        / "hybas_as_lev01-12_v1c"
        / f"hybas_as_lev{config.hydrobasins_level:02d}_v1c.shp"
    )
    if not basin_path.is_file():
        raise FileNotFoundError(f"AOI coverage audit input missing: {basin_path}")
    bundle = validate_aoi_bundle(aoi_dir, allow_legacy=True)
    files = [aoi_dir / f"{name}.geoparquet" for name in AOI_NAMES]
    files += [admin_path, config_path]
    files += [basin_path.with_suffix(suffix) for suffix in (".shp", ".shx", ".dbf", ".prj")]
    input_checksums = {
        str(path.relative_to(paths.root)): sha256_file(path) for path in files if path.is_file()
    }
    basins = gpd.read_file(basin_path, columns=["HYBAS_ID", "NEXT_DOWN"])
    core = gpd.read_parquet(core_path).to_crs(basins.crs)
    admin = gpd.read_parquet(admin_path).to_crs(basins.crs)
    local = gpd.read_parquet(local_path)
    national = gpd.read_parquet(national_path)
    selected = select_basins_with_upstream(basins, core.geometry.union_all(), config.upstream_hops)
    local_ids = tuple(int(value) for value in selected.HYBAS_ID)
    if bundle["status"] == "committed":
        national_ids = tuple(bundle["national_basin_ids"])
        if set(local_ids) != set(bundle["local_basin_ids"]):
            raise ValueError("AOI bundle local basin IDs differ from current source selection")
        id_evidence = "committed_bundle"
    else:
        national_selected = select_basins_with_upstream(
            basins,
            admin.geometry.union_all(),
            config.upstream_hops,
        )
        national_ids = tuple(int(value) for value in national_selected.HYBAS_ID)
        id_evidence = "legacy_reconstructed_from_source_admin_and_config"
    report = inspect_aoi_coverage(local, national, local_ids, national_ids)
    # A successful initial validation does not pin subsequent filesystem reads.
    # Reject concurrent publication, including legacy-to-committed transitions,
    # before returning evidence with an obsolete bundle identity or checksums.
    if validate_aoi_bundle(aoi_dir, allow_legacy=True) != bundle:
        raise ValueError("AOI bundle changed during coverage audit; retry")
    observed_checksums = {
        str(path.relative_to(paths.root)): sha256_file(path) for path in files if path.is_file()
    }
    if observed_checksums != input_checksums:
        raise ValueError("AOI bundle or source inputs changed during coverage audit; retry")
    return {
        "schema_version": "aoi-coverage-audit-v1",
        "coverage": report.to_document(),
        "national_basin_ids": national_ids,
        "basin_id_evidence": id_evidence,
        "bundle_status": bundle["status"],
        "bundle_id": bundle["bundle_id"],
        "input_checksums": input_checksums,
        "snapshot_refs": dict(snapshot_refs or {}),
        "snapshot_evidence_status": "caller_pinned"
        if snapshot_refs
        else "not_inspected_local_files_only",
        "coverage_passed": bool(
            report.local_geometry_valid
            and report.national_geometry_valid
            and not report.missing_national_basin_ids
            and report.uncovered_area_m2 <= COVERAGE_TOLERANCE_M2
        ),
    }
