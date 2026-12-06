"""Crossing geometry settings and explicit approvals for legacy River audits."""

from pathlib import Path, PurePosixPath
from typing import Annotated, Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, StringConstraints, field_validator

NonemptyText = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]


class LegacyRiverVersion(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    pipeline_run_id: NonemptyText
    river_version: NonemptyText


class CrossingsConfig(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, allow_inf_nan=False)

    pipeline_id: Literal["silver_river_crossings"] = "silver_river_crossings"
    network_scope: Literal["basin", "routing"] = "basin"
    target_crs: Literal["EPSG:4326"] = "EPSG:4326"
    measurement_crs: Literal["EPSG:32648"] = "EPSG:32648"
    coordinate_precision: int = Field(default=7, ge=0, le=12, strict=True)
    tolerance_m: float = Field(default=0.25, gt=0, strict=True)
    include_osm_waterways: bool = Field(default=False, strict=True)
    osm_duplicate_tolerance_m: float = Field(default=15.0, ge=0, strict=True)
    geometry_processing_version: NonemptyText = "crossing-v1"
    contract_version: NonemptyText = "v1"
    quality_policy_path: str = "config/quality/silver_river_crossings.yaml"
    legacy_river_versions: tuple[LegacyRiverVersion, ...] = ()

    @field_validator("quality_policy_path")
    @classmethod
    def relative_policy(cls, value: str) -> str:
        path = PurePosixPath(value)
        if path.is_absolute() or ".." in path.parts or path.suffix != ".yaml":
            raise ValueError("quality_policy_path must be repository-relative YAML")
        return value

    @field_validator("legacy_river_versions")
    @classmethod
    def unique_legacy_runs(
        cls, versions: tuple[LegacyRiverVersion, ...]
    ) -> tuple[LegacyRiverVersion, ...]:
        if len({entry.pipeline_run_id for entry in versions}) != len(versions):
            raise ValueError("each legacy River run must approve exactly one version")
        return tuple(sorted(versions, key=lambda entry: entry.pipeline_run_id))


def load_crossings_config(path: Path) -> CrossingsConfig:
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise TypeError("crossings config must be a mapping")
    return CrossingsConfig.model_validate(raw)
