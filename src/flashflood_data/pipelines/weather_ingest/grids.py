"""Stable global grid definitions and Iceberg registration for weather providers."""

import json
import math
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
from typing import Protocol

import geopandas as gpd
import shapely
from shapely.geometry.base import BaseGeometry

from flashflood_data.shared.spatial_grid import (
    GridDefinition,
    build_grid_rows,
    grid_cell_center,
)

__all__ = [
    "GridDefinition",
    "GridRegistration",
    "WeatherGridRegistry",
    "build_grid_rows",
    "grid_cell_center",
    "grid_definition_for_provider",
]

SELECTION_VERSION = "cell-selection-v1"


def cell_selection_digest(grid_version: str, indices: Iterable[int]) -> str:
    """Hash a complete cell set independently of ordering; reject ambiguous input."""
    values = tuple(indices)
    if not values or any(not isinstance(i, int) or isinstance(i, bool) or i < 0 for i in values):
        raise ValueError("cell indices must be nonempty nonnegative integers")
    if len(set(values)) != len(values):
        raise ValueError("cell indices must be unique")
    canonical = json.dumps(
        {"source_grid_version": grid_version, "cell_indices": sorted(values)},
        sort_keys=True,
        separators=(",", ":"),
    )
    return sha256(canonical.encode()).hexdigest()

@dataclass(frozen=True)
class GridRegistration:
    """Registered provider grid and current AOI's stable source-cell mapping."""

    source_grid_version: str
    scope_id: str
    cell_index_by_grid_id: Mapping[str, int]
    definition: GridDefinition

    cell_selection_digest: str = ""
    selection_version: str = SELECTION_VERSION
    required_cell_count: int = 0

    def __post_init__(self) -> None:
        if self.source_grid_version != self.definition.source_grid_version:
            raise ValueError("grid registration version does not match its definition")
        indices = tuple(self.cell_index_by_grid_id.values())
        digest = cell_selection_digest(self.source_grid_version, indices)
        for grid_id, index in self.cell_index_by_grid_id.items():
            grid_cell_center(self.definition, grid_id)
            row, col = (int(part.split("=")[1]) for part in grid_id.split(","))
            if index != row * self.definition.width + col:
                raise ValueError("grid registration cell index does not match its definition")
        if self.cell_selection_digest and self.cell_selection_digest != digest:
            raise ValueError("grid registration selection digest mismatch")
        if self.required_cell_count not in (0, len(indices)):
            raise ValueError("grid registration required cell count mismatch")
        if self.selection_version != SELECTION_VERSION:
            raise ValueError("unsupported cell selection version")
        object.__setattr__(self, "cell_selection_digest", digest)
        object.__setattr__(self, "required_cell_count", len(indices))

    def to_document(self) -> dict[str, object]:
        """Return a JSON-safe Airflow XCom document."""
        return {
            "source_grid_version": self.source_grid_version,
            "scope_id": self.scope_id,
            "cell_selection_digest": self.cell_selection_digest,
            "selection_version": self.selection_version,
            "required_cell_count": self.required_cell_count,
            "cell_index_by_grid_id": dict(self.cell_index_by_grid_id),
            "definition": {
                name: getattr(self.definition, name) for name in GridDefinition.__dataclass_fields__
                if getattr(self.definition, name) is not None
            },
        }

    @classmethod
    def from_document(cls, document: Mapping[str, object]) -> "GridRegistration":
        """Validate and reconstruct a registration passed between Airflow tasks."""
        definition_doc = document.get("definition")
        mapping = document.get("cell_index_by_grid_id")
        if not isinstance(definition_doc, Mapping) or not isinstance(mapping, Mapping):
            raise TypeError("invalid weather grid registration document")
        definition = GridDefinition(**definition_doc)
        if document.get("source_grid_version") != definition.source_grid_version:
            raise ValueError("grid registration version does not match its definition")
        return cls(
            source_grid_version=definition.source_grid_version,
            scope_id=str(document["scope_id"]),
            cell_index_by_grid_id={str(key): int(value) for key, value in mapping.items()},
            definition=definition,
            cell_selection_digest=str(document.get("cell_selection_digest", "")),
            selection_version=str(document.get("selection_version", SELECTION_VERSION)),
            required_cell_count=int(document.get("required_cell_count", 0)),
        )


class _GridWriter(Protocol):
    def get_keyed_rows(self, identifier, key, *, create_if_missing: bool = True): ...

    def upsert_keyed_rows(self, identifier, key_fields, rows): ...


def grid_definition_for_provider(provider: str, resolution: float) -> GridDefinition:
    """Return the approved global alignment for one weather provider."""
    if provider == "gfs_surface":
        step = 360.0 / 3072
        if not math.isclose(resolution, step, abs_tol=1e-12):
            raise ValueError("GFS surface flux requires the native N768 Gaussian grid")
        return GridDefinition.create(
            source_id=provider, resolution_x=step, resolution_y=step,
            north=90.0, west=-step / 2, width=3072, height=1536, gaussian_order=768,
        )
    if provider == "pdir_now":
        if not math.isclose(resolution, 0.04, abs_tol=1e-12):
            raise ValueError("PDIR-Now requires its native 0.04-degree grid")
        return GridDefinition.create(
            source_id=provider, resolution_x=0.04, resolution_y=0.04,
            north=60.0, west=0.0, width=9000, height=3000,
        )
    if not math.isclose(resolution, 0.1, abs_tol=1e-12):
        raise ValueError("weather source grids currently require 0.1-degree resolution")
    if provider == "gsmap":
        return GridDefinition.create(
            source_id="gsmap",
            resolution_x=resolution,
            resolution_y=resolution,
            north=60.0,
            west=0.0,
            width=3600,
            height=1200,
        )
    if provider == "era5_land":
        # ERA5-Land coordinate points lie on 0.1-degree multiples. Cell edges
        # therefore start half a cell west/north of those coordinate centers.
        return GridDefinition.create(
            source_id="era5_land",
            resolution_x=resolution,
            resolution_y=resolution,
            north=90.05,
            west=-180.05,
            width=3600,
            height=1801,
        )
    if provider == "ifs_openmeteo":
        return GridDefinition.create(
            source_id="ifs_openmeteo",
            resolution_x=resolution,
            resolution_y=resolution,
            north=90.0,
            west=-180.0,
            width=3600,
            height=1800,
        )
    raise ValueError(f"unsupported weather grid provider: {provider}")


def _scope_id(name: str, geometry: BaseGeometry) -> str:
    normalized = shapely.normalize(geometry)
    digest = sha256(shapely.to_wkb(normalized, byte_order=1)).hexdigest()[:16]
    return f"{name}-{digest}"


def _load_geometry(root: Path, configured: Path) -> BaseGeometry:
    path = configured if configured.is_absolute() else root / configured
    if not path.is_file():
        raise FileNotFoundError(f"weather grid scope is missing: {path}")
    frame = gpd.read_parquet(path, columns=["geometry"])
    if frame.empty or frame.crs is None:
        raise ValueError(f"weather grid scope must be georeferenced: {path}")
    geographic = frame if frame.crs.to_epsg() == 4326 else frame.to_crs("EPSG:4326")
    geometry = geographic.geometry.union_all()
    if geometry.is_empty:
        raise ValueError(f"weather grid scope is empty: {path}")
    return geometry


def require_pdir_scope_coverage(scope: BaseGeometry, rows: list[dict[str, object]]) -> None:
    from flashflood_data.pipelines.study_area.diagnostics import COVERAGE_TOLERANCE_M2

    covered = shapely.union_all(
        shapely.from_wkb([row["geometry_wkb"] for row in rows]), grid_size=1e-9,
    )
    uncovered = scope.difference(covered)
    remaining_m2 = float(gpd.GeoSeries([uncovered], crs=4326).to_crs(6933).area.iloc[0])
    if remaining_m2 > COVERAGE_TOLERANCE_M2:
        raise ValueError(f"PDIR-Now grid leaves {remaining_m2:.3f} m² of the weather AOI uncovered")


class WeatherGridRegistry:
    """Register the national provider grid and mark cells used by the current AOI."""

    IDENTIFIER = ("silver", "source_grid")
    KEY_FIELDS = ("source_id", "source_grid_version", "source_grid_id")
    _IMMUTABLE_FIELDS = (
        "source_id",
        "source_grid_version",
        "source_grid_id",
        "cell_index",
        "row_index",
        "column_index",
        "geometry_wkb",
        "bbox_wgs84",
        "centroid_lon",
        "centroid_lat",
        "resolution_x",
        "resolution_y",
        "crs",
    )

    def __init__(self, writer: _GridWriter, root: Path) -> None:
        self.writer = writer
        self.root = root

    def ensure_grid(
        self,
        *,
        definition: GridDefinition,
        grid_scope_path: Path,
        aoi_path: Path,
        spatial_scope_name: str,
    ) -> GridRegistration:
        registration, changed = self._plan_registration(
            definition, grid_scope_path, aoi_path, spatial_scope_name
        )
        for offset in range(0, len(changed), 500):
            self.writer.upsert_keyed_rows(
                self.IDENTIFIER, self.KEY_FIELDS, changed[offset : offset + 500]
            )
        return registration

    def find_registered_grid(
        self,
        *,
        definition: GridDefinition,
        grid_scope_path: Path,
        aoi_path: Path,
        spatial_scope_name: str,
    ) -> GridRegistration | None:
        """Read the registration only when all required cells and scope tags are present."""
        registration, changed = self._plan_registration(
            definition, grid_scope_path, aoi_path, spatial_scope_name
        )
        return None if changed else registration

    def _plan_registration(
        self,
        definition: GridDefinition,
        grid_scope_path: Path,
        aoi_path: Path,
        spatial_scope_name: str,
    ) -> tuple[GridRegistration, list[dict[str, object]]]:
        national = _load_geometry(self.root, grid_scope_path)
        local = _load_geometry(self.root, aoi_path)
        national_scope_id = _scope_id("vietnam-hydrological", national)
        local_scope_id = _scope_id(spatial_scope_name, local)
        rows = build_grid_rows(definition, national.union(local), national_scope_id)
        local_rows = build_grid_rows(definition, local, local_scope_id)
        if definition.source_id == "pdir_now":
            require_pdir_scope_coverage(local, local_rows)
        local_ids = {str(row["source_grid_id"]) for row in local_rows}
        for row in rows:
            if row["source_grid_id"] in local_ids:
                row["scope_ids"] = sorted({national_scope_id, local_scope_id})

        existing = self.writer.get_keyed_rows(
            self.IDENTIFIER,
            {
                "source_id": definition.source_id,
                "source_grid_version": definition.source_grid_version,
            },
            create_if_missing=False,
        )
        existing_by_id = {str(row["source_grid_id"]): row for row in existing}
        # Older scopes remain valid history even when a scope contracts. Validate
        # their global definition rather than mistaking an AOI boundary for it.
        for stored in existing:
            grid_id = str(stored["source_grid_id"])
            lat, lon = grid_cell_center(definition, grid_id)
            expected = next(
                row
                for row in build_grid_rows(definition, shapely.Point(lon, lat), "validate")
                if row["source_grid_id"] == grid_id
            )
            if any(stored[field] != expected[field] for field in self._IMMUTABLE_FIELDS):
                raise ValueError(f"source grid cell has changed definition: {grid_id}")
        changed: list[dict[str, object]] = []
        for row in rows:
            stored = existing_by_id.get(str(row["source_grid_id"]))
            if stored is not None and any(
                stored[field] != row[field] for field in self._IMMUTABLE_FIELDS
            ):
                raise ValueError(
                    f"source grid cell has changed definition: {row['source_grid_id']}"
                )
            if stored is not None:
                row["scope_ids"] = sorted({*stored.get("scope_ids", []), *row["scope_ids"]})
            if stored != row:
                changed.append(row)

        current = {
            str(row["source_grid_id"]): int(row["cell_index"])
            for row in rows
            if local_scope_id in row["scope_ids"]
        }
        if not current:
            raise ValueError("current weather AOI does not intersect the provider grid")
        registration = GridRegistration(
            source_grid_version=definition.source_grid_version,
            scope_id=local_scope_id,
            cell_index_by_grid_id=current,
            definition=definition,
        )
        return registration, changed
