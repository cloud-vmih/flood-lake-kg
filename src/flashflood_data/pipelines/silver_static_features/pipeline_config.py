"""Configuration for the Silver basin static feature pipeline."""

from itertools import pairwise
from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, model_validator


class InputTables(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    basin: str = "silver.dim_basin"
    raster: str = "bronze.raster_coverage"
    atlas: str = "bronze.basin_polygon_raw"
    river: str = "bronze.river_reach_raw"
    source_objects: str = "meta.source_objects"


class OutputTables(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    feature: str = "silver.basin_static_feature"
    lineage: str = "silver.basin_feature_lineage"
    derived_objects: str = "meta.derived_objects"


class StaticFeaturePipelineConfig(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    pipeline_id: str = Field(min_length=1)
    contract_version: str = Field(min_length=1)
    transform_version: str = Field(min_length=1)
    revision_policy_version: str = Field(min_length=1)
    feature_groups: tuple[Literal["terrain", "soil", "landcover", "atlas", "hydrology"], ...] = Field(
        default=("terrain",), min_length=1, max_length=5,
    )

    input_tables: InputTables
    output_tables: OutputTables

    hydrology_method: Literal["context-priority-flood-d8-kirpich-v3"] = "context-priority-flood-d8-kirpich-v3"
    hydrology_context_buffer_m: float = Field(default=1000, gt=0, allow_inf_nan=False)
    outlet_snap_tolerance_m: float = Field(default=500, gt=0, allow_inf_nan=False)
    stream_threshold_cells: int = Field(default=100, gt=0)
    enable_group_cache: bool = True
    batch_size: int = Field(gt=0)
    processing_crs: str = Field(min_length=1)
    terrain_resolution_m: int = Field(gt=0)
    min_valid_coverage_fraction: float = Field(default=0.99, gt=0, le=1, allow_inf_nan=False)
    soil_depth_bands_cm: tuple[tuple[int, int], ...]

    @model_validator(mode="after")
    def validate_depth_bands(self) -> "StaticFeaturePipelineConfig":
        if len(set(self.feature_groups)) != len(self.feature_groups) or "terrain" not in self.feature_groups:
            raise ValueError("feature groups must be unique and include terrain")
        if self.hydrology_context_buffer_m <= self.outlet_snap_tolerance_m:
            raise ValueError("hydrology context must extend beyond outlet snap tolerance")
        bands = self.soil_depth_bands_cm

        if not bands:
            raise ValueError("soil depth bands must not be empty")

        for start, end in bands:
            if start < 0 or end <= start:
                raise ValueError("soil depth bands require 0 <= start < end")

        ordered = sorted(bands)
        for previous, current in pairwise(ordered):
            if current[0] < previous[1]:
                raise ValueError("soil depth bands must not overlap")

        if "soil" in self.feature_groups and bands != ((0, 30),):
            raise ValueError("production soil currently supports only the 0-30 cm contract")
        return self


def load_static_feature_pipeline_config(
    path: Path,
) -> StaticFeaturePipelineConfig:
    """Load and validate one explicitly selected pipeline configuration."""
    with path.open(encoding="utf-8") as stream:
        document = yaml.safe_load(stream)

    if not isinstance(document, dict):
        raise TypeError("static feature pipeline config must be a mapping")

    return StaticFeaturePipelineConfig.model_validate(document)
