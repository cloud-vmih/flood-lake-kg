"""Validated configuration for WorldPop cell registration."""

from __future__ import annotations

import hashlib
from pathlib import Path, PurePosixPath
from typing import Literal

import yaml
from pydantic import BaseModel, ConfigDict, field_validator, model_validator

ADMIN_BOUNDARY_PATHS = {
    "sonla_2025": "dataset/harmonized/admin/admin_commune_2025.geoparquet",
    "gadm_4_1": "dataset/harmonized/admin/admin_commune_historical.geoparquet",
}


def admin_boundary_versions(root: Path) -> dict[str, str]:
    return {
        name: hashlib.sha256((root / path).read_bytes()).hexdigest()
        for name, path in ADMIN_BOUNDARY_PATHS.items()
    }


def admin_boundaries_hash(versions: dict[str, str]) -> str:
    return hashlib.sha256(
        b"".join(bytes.fromhex(versions[name]) for name in ADMIN_BOUNDARY_PATHS)
    ).hexdigest()


def population_config_hash(root: Path, config: PopulationConfig, boundaries_hash: str) -> str:
    paths = ("config/pipelines/silver/population.yaml", config.aoi_path, config.quality_policy_path)
    return hashlib.sha256(
        b"".join((root / path).read_bytes() for path in paths) + bytes.fromhex(boundaries_hash)
    ).hexdigest()


class PopulationGlobalGrid(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    transform: tuple[float, float, float, float, float, float]
    width: int
    height: int
    crs: str

    @model_validator(mode="after")
    def validate_grid(self) -> PopulationGlobalGrid:
        a, b, _, d, e, _ = self.transform
        if a <= 0 or e >= 0 or b != 0 or d != 0 or self.width < 1 or self.height < 1:
            raise ValueError("population parent grid must be north-up with positive dimensions")
        return self


class PopulationConfig(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    pipeline_id: Literal["silver_population"]
    contract_version: str
    source_id: str
    reference_year: int
    input_tables: dict[str, str]
    output_tables: dict[str, str]
    parent_grid: PopulationGlobalGrid
    aoi_path: str
    metric_crs: str
    population_semantics: Literal["count_per_cell", "density_per_area"]
    population_unit: str
    nodata_policy: Literal["preserve_null"]
    block_size: int
    algorithm_version: str
    revision_policy_version: str
    quality_policy_path: str

    @field_validator("contract_version", "source_id", "aoi_path", "metric_crs",
                     "population_unit", "algorithm_version", "revision_policy_version",
                     "quality_policy_path")
    @classmethod
    def nonempty(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("population config text fields must not be empty")
        return value.strip()

    @model_validator(mode="after")
    def validate_contract(self) -> PopulationConfig:
        if self.reference_year < 1900 or self.reference_year > 2200:
            raise ValueError("reference_year is outside the supported range")
        if self.input_tables != {"raster_coverage": "bronze.raster_coverage",
                                 "source_objects": "meta.source_objects",
                                 "basins": "silver.dim_basin"}:
            raise ValueError("population inputs must pin raster coverage, Meta objects and basins")
        if self.output_tables != {"population": "silver.population_grid",
                                  "grid": "silver.source_grid",
                                  "admin": "silver.population_by_admin",
                                  "basin": "silver.population_by_basin"}:
            raise ValueError("population may publish only its contracted tables")
        if self.block_size < 16:
            raise ValueError("population raster block_size must be at least 16")
        if self.population_semantics == "count_per_cell" and self.population_unit != "persons":
            raise ValueError("count_per_cell population must use persons")
        if self.population_semantics == "density_per_area" and self.population_unit not in {
            "persons_per_square_meter", "persons_per_square_kilometer"
        }:
            raise ValueError("density population unit must specify square meters or kilometers")
        for field, suffix in (("aoi_path", ".geoparquet"),
                              ("quality_policy_path", ".yaml")):
            path = PurePosixPath(getattr(self, field))
            if path.is_absolute() or ".." in path.parts or path.suffix != suffix:
                raise ValueError(f"{field} must be a repository-relative {suffix} path")
        return self


def load_population_config(path: Path) -> PopulationConfig:
    value = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    if not isinstance(value, dict):
        raise TypeError("population config must be a mapping")
    return PopulationConfig.model_validate(value)
