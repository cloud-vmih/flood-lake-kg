"""Deterministic national subsets of large HydroSHEDS/HydroATLAS vectors."""

from __future__ import annotations

from collections.abc import Collection
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path

import geopandas as gpd
import pandas as pd
import pyogrio

from flashflood_data.pipelines.static_landing.adapters.hydro_fields import BASINATLAS_RAW_FIELDS
from flashflood_data.pipelines.study_area.diagnostics import validate_aoi_bundle

_FEATURE_IDS = {
    "hydrobasins_v1c": "HYBAS_ID",
    "basinatlas_v10": "HYBAS_ID",
    "hydrorivers_v10": "HYRIV_ID",
}
_OUTPUT_NAMES = {
    "hydrobasins_v1c": "hydrobasins_l12_vietnam_h1.shp",
    "basinatlas_v10": "basinatlas_l12_vietnam_h1.shp",
    "hydrorivers_v10": "hydrorivers_vietnam_h1.shp",
}
_ID_QUERY_CHUNK_SIZE = 500


@dataclass(frozen=True)
class HydroSubsetResult:
    path: Path
    source_feature_count: int
    selected_feature_count: int
    selected_hybas_ids: tuple[int, ...]
    aoi_checksum: str
    aoi_bundle_id: str
    selected_feature_ids_checksum: str
    required_local_feature_count: int
    required_local_feature_ids_checksum: str
    selection_version: str = "vietnam-l12-h1-v2-coverage"


def _ids_checksum(ids: Collection[int]) -> str:
    return sha256(",".join(map(str, sorted(set(map(int, ids))))).encode("ascii")).hexdigest()


def _aoi(path: Path) -> gpd.GeoDataFrame:
    if not path.is_file():
        raise FileNotFoundError(path)
    layer = gpd.read_parquet(path)
    if layer.empty or layer.crs is None or layer.geometry.is_empty.any():
        raise ValueError("national hydrological AOI is empty or has no CRS")
    return layer


def _source_columns(source_id: str, source_path: Path) -> list[str] | None:
    if source_id != "basinatlas_v10":
        return None
    fields = tuple(map(str, pyogrio.read_info(source_path)["fields"]))
    by_lower = {field.lower(): field for field in fields}
    selected = [
        by_lower[name.lower()] for name in BASINATLAS_RAW_FIELDS if name.lower() in by_lower
    ]
    if "hybas_id" not in by_lower:
        raise ValueError("basinatlas_v10 is missing HYBAS_ID")
    return selected


def _integer_ids(frame: gpd.GeoDataFrame, name: str) -> pd.Series:
    if name not in frame.columns:
        raise ValueError(f"hydro source is missing {name}")
    values = pd.to_numeric(frame[name], errors="raise").astype("int64")
    if values.duplicated().any():
        raise ValueError(f"hydro source contains duplicate {name} values")
    return values


def _normalize_dbf_date(path: Path) -> None:
    """Remove the current date from a staged dBASE header for byte-stable bundles."""
    with path.open("r+b") as stream:
        header = stream.read(4)
        if len(header) != 4:
            raise ValueError("curated Shapefile has a truncated dBASE header")
        stream.seek(1)
        stream.write(bytes((80, 1, 1)))


def _read_basinatlas_ids(
    source_path: Path,
    columns: list[str] | None,
    wanted: set[int],
    source_crs: str,
    bounds: tuple[float, float, float, float],
) -> gpd.GeoDataFrame:
    """Read nearby rows first, then recover geometry-drifted rows by key."""
    if not wanted:
        raise ValueError("BasinATLAS subset requires at least one HydroBASINS ID")
    nearby = pyogrio.read_dataframe(source_path, bbox=bounds, columns=columns)
    nearby_ids = set(_integer_ids(nearby, "HYBAS_ID"))
    missing = sorted(wanted - nearby_ids)
    frames = [nearby]
    frames.extend(
        pyogrio.read_dataframe(
            source_path,
            where=f"HYBAS_ID IN ({','.join(map(str, missing[offset : offset + _ID_QUERY_CHUNK_SIZE]))})",
            columns=columns,
        )
        for offset in range(0, len(missing), _ID_QUERY_CHUNK_SIZE)
    )
    return gpd.GeoDataFrame(
        pd.concat(frames, ignore_index=True), geometry="geometry", crs=source_crs
    )


def build_hydro_subset(
    source_id: str,
    source_path: Path,
    aoi_path: Path,
    output_dir: Path,
    *,
    selected_hybas_ids: Collection[int] | None = None,
) -> HydroSubsetResult:
    """Write a complete-feature national subset ready for deterministic bundling."""
    if source_id not in _FEATURE_IDS:
        raise ValueError(f"unsupported hydro subset source: {source_id}")
    bundle = validate_aoi_bundle(aoi_path.parent)
    if aoi_path.name != "vietnam_hydrological_aoi.geoparquet":
        raise ValueError("hydro subset requires the committed national hydrological AOI")
    aoi_checksum = str(bundle["members"][aoi_path.name]["checksum"])
    if not source_path.is_file():
        raise FileNotFoundError(source_path)
    info = pyogrio.read_info(source_path)
    source_crs = info.get("crs")
    if not source_crs:
        raise ValueError("hydro source has no CRS")
    national = _aoi(aoi_path).to_crs(source_crs)
    geometry = national.geometry.union_all()
    wanted = (
        {int(value) for value in selected_hybas_ids} if selected_hybas_ids is not None else None
    )
    if source_id == "basinatlas_v10":
        if wanted is None:
            raise ValueError("BasinATLAS subset requires selected HydroBASINS IDs")
        frame = _read_basinatlas_ids(
            source_path,
            _source_columns(source_id, source_path),
            wanted,
            source_crs,
            geometry.bounds,
        )
    else:
        frame = pyogrio.read_dataframe(
            source_path,
            bbox=geometry.bounds,
            columns=_source_columns(source_id, source_path),
        )
    if frame.crs is None:
        raise ValueError("hydro source has no CRS")
    if source_id != "basinatlas_v10":
        frame = frame.loc[frame.geometry.intersects(geometry)].copy()
    id_field = _FEATURE_IDS[source_id]
    ids = _integer_ids(frame, id_field)
    if source_id == "basinatlas_v10":
        assert wanted is not None
        frame = frame.loc[ids.isin(wanted)].copy()
        ids = _integer_ids(frame, id_field)
        if set(ids) != wanted:
            missing = sorted(wanted - set(ids))
            raise ValueError(f"BasinATLAS is missing selected HYBAS_ID values: {missing}")
    if frame.empty:
        raise ValueError(f"{source_id} national subset contains no features")
    frame[id_field] = ids
    frame = frame.sort_values(id_field).reset_index(drop=True)
    # Independently query the local native source to prove that the national
    # subset retains all required local features. Do not clip whole reaches.
    local = _aoi(aoi_path.parent / "hydrological_aoi.geoparquet").to_crs(source_crs)
    local_geometry = local.geometry.union_all()
    local_native = pyogrio.read_dataframe(
        source_path,
        bbox=local_geometry.bounds,
        columns=[id_field],
    )
    local_native = local_native.loc[local_native.geometry.intersects(local_geometry)]
    required_local_ids = set(_integer_ids(local_native, id_field))
    if source_id == "basinatlas_v10":
        # BasinATLAS's geometry can drift from the authoritative HydroBASINS ID
        # selection; audit the ID requirement rather than adding unrelated rows.
        required_local_ids &= wanted
    missing_local = required_local_ids - set(frame[id_field])
    if missing_local:
        raise ValueError(
            f"{source_id} subset is missing required local features: {sorted(missing_local)}"
        )
    output_dir.mkdir(parents=True, exist_ok=True)
    target = output_dir / _OUTPUT_NAMES[source_id]
    frame.to_file(target, driver="ESRI Shapefile", index=False)
    _normalize_dbf_date(target.with_suffix(".dbf"))
    written = pyogrio.read_dataframe(target, columns=[id_field])
    if tuple(_integer_ids(written, id_field)) != tuple(frame[id_field]):
        raise ValueError("hydro subset write changed native source feature IDs")
    if not written.geometry.geom_equals(frame.geometry).all():
        raise ValueError("hydro subset write changed native source geometries")
    hybas_ids = (
        tuple(int(value) for value in frame["HYBAS_ID"]) if "HYBAS_ID" in frame.columns else ()
    )
    # Reading native sources and writing a subset may outlive an AOI publication.
    # Never label a payload made with reopened members as the earlier bundle.
    if validate_aoi_bundle(aoi_path.parent) != bundle:
        raise ValueError("AOI bundle changed during hydro subset construction; retry")
    return HydroSubsetResult(
        path=target,
        source_feature_count=int(info["features"]),
        selected_feature_count=len(frame),
        selected_hybas_ids=hybas_ids,
        aoi_checksum=aoi_checksum,
        aoi_bundle_id=str(bundle["bundle_id"]),
        selected_feature_ids_checksum=_ids_checksum(tuple(frame[id_field])),
        required_local_feature_count=len(required_local_ids),
        required_local_feature_ids_checksum=_ids_checksum(required_local_ids),
    )
