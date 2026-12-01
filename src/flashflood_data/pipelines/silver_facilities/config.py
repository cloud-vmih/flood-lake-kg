"""Validated source selection and versioning policy for Silver facilities."""

from __future__ import annotations

from pathlib import Path, PurePosixPath
from typing import Literal

import yaml
from pydantic import BaseModel, ConfigDict, field_validator, model_validator


class FacilitiesConfig(BaseModel):
    """Credential-free, reviewable contract for one facilities build."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    pipeline_id: Literal["silver_facilities"]
    contract_version: str
    input_tables: dict[str, str]
    output_tables: dict[str, str]
    osm_source_id: str
    tag_mapping: dict[str, dict[str, str]]
    allowed_facility_types: tuple[str, ...]
    metric_crs: str
    aoi_path: str
    aoi_hash: str
    mapping_version: str
    geometry_processing_version: str
    algorithm_version: str
    revision_policy_version: str
    quality_policy_path: str

    @field_validator(
        "contract_version", "metric_crs", "aoi_hash", "osm_source_id", "geometry_processing_version",
        "algorithm_version", "mapping_version", "revision_policy_version",
    )
    @classmethod
    def require_nonempty_text(cls, value: str) -> str:
        normalized = value.strip()
        if not normalized:
            raise ValueError("facilities config values must not be empty")
        return normalized

    @field_validator("allowed_facility_types")
    @classmethod
    def require_unique_types(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        normalized = tuple(item.strip() for item in value)
        if not normalized or any(not item for item in normalized) or len(set(normalized)) != len(normalized):
            raise ValueError("allowed_facility_types must be non-empty and unique")
        return normalized

    @field_validator("tag_mapping")
    @classmethod
    def require_mapping(cls, value: dict[str, dict[str, str]]) -> dict[str, dict[str, str]]:
        if not value or any(not key.strip() or not mapping for key, mapping in value.items()):
            raise ValueError("tag_mapping must contain non-empty tag rules")
        if any(not tag_value.strip() or not facility_type.strip()
               for mapping in value.values() for tag_value, facility_type in mapping.items()):
            raise ValueError("tag_mapping values cannot be empty")
        return value

    @model_validator(mode="after")
    def validate_contract(self) -> FacilitiesConfig:
        if self.input_tables != {
            "osm": "bronze.osm_feature_raw",
            "source_objects": "meta.source_objects",
            "basin": "silver.dim_basin",
        }:
            raise ValueError("facilities inputs must pin OSM, source objects, and basin tables")
        if self.output_tables != {
            "facility": "silver.dim_facility",
            "relation": "silver.facility_basin",
        }:
            raise ValueError("facilities may publish only its two contracted Silver tables")
        mapped_types = {value for mapping in self.tag_mapping.values() for value in mapping.values()}
        if mapped_types - set(self.allowed_facility_types):
            raise ValueError("tag_mapping contains types outside allowed_facility_types")
        for field, suffix in (("aoi_path", ".geoparquet"), ("quality_policy_path", ".yaml")):
            path = PurePosixPath(getattr(self, field))
            if path.is_absolute() or ".." in path.parts or path.suffix != suffix:
                raise ValueError(f"{field} must be a repository-relative {suffix} path")
        return self


def load_facilities_config(path: Path) -> FacilitiesConfig:
    """Load and validate one facilities YAML document."""
    document = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    if not isinstance(document, dict):
        raise TypeError("facilities config must be a mapping")
    return FacilitiesConfig.model_validate(document)
