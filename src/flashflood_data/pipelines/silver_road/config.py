"""Road graph, input and scope policy."""

from __future__ import annotations

import math
from pathlib import Path, PurePosixPath
from typing import Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator


class RoadOutputTables(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    node: Literal["silver.dim_road_node"] = "silver.dim_road_node"
    edge: Literal["silver.dim_road_edge"] = "silver.dim_road_edge"
    basin: Literal["silver.road_basin"] = "silver.road_basin"


class RoadNetworkConfig(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    pipeline_id: Literal["silver_road_network"] = "silver_road_network"
    source_id: Literal["geofabrik_vietnam_snapshot"] = "geofabrik_vietnam_snapshot"
    input_table: Literal["bronze.osm_feature_raw"] = "bronze.osm_feature_raw"
    source_object_table: Literal["meta.source_objects"] = "meta.source_objects"
    basin_table: Literal["silver.dim_basin"] = "silver.dim_basin"
    network_scope: Literal["basin", "routing"] = "basin"
    output_tables: RoadOutputTables = Field(default_factory=RoadOutputTables)
    target_crs: Literal["EPSG:4326"] = "EPSG:4326"
    measurement_crs: Literal["EPSG:32648"] = "EPSG:32648"
    highway_classes: tuple[str, ...]
    local_evidence_classes: tuple[str, ...] = ()
    require_osm_node_refs: bool = False
    # WGS84 decimal digits for representation noise only. No proximity snapping.
    coordinate_precision: int = Field(default=7, ge=6, le=9, strict=True)
    speed_kmh_by_class: dict[str, float] = Field(default_factory=dict)
    transform_version: str
    graph_version: str
    geometry_processing_version: str
    contract_version: str
    quality_policy_path: str

    @field_validator("highway_classes", "local_evidence_classes")
    @classmethod
    def valid_classes(cls, value: tuple[str, ...]) -> tuple[str, ...]:
        if len(value) != len(set(value)) or any(
            not item or item != item.strip().lower() for item in value
        ):
            raise ValueError("highway classes must be distinct normalized labels")
        return value

    @field_validator(
        "transform_version", "graph_version", "geometry_processing_version", "contract_version"
    )
    @classmethod
    def nonempty_version(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("road versions must be nonempty")
        return value.strip()

    @field_validator("quality_policy_path")
    @classmethod
    def relative_policy(cls, value: str) -> str:
        path = PurePosixPath(value)
        if path.is_absolute() or ".." in path.parts or path.suffix != ".yaml":
            raise ValueError("quality_policy_path must be repository-relative YAML")
        return value

    @model_validator(mode="after")
    def validate_network_policy(self) -> RoadNetworkConfig:
        main = set(self.highway_classes)
        local = set(self.local_evidence_classes)
        if not main or main & local:
            raise ValueError("main and evidence-only highway classes must be disjoint")
        if any(
            key not in main | local or not math.isfinite(speed) or speed <= 0
            for key, speed in self.speed_kmh_by_class.items()
        ):
            raise ValueError(
                "speed policy requires finite positive speeds for allowed highway classes"
            )
        return self

    @property
    def algorithm_version(self) -> str:
        return f"{self.transform_version}:{self.graph_version}:{self.geometry_processing_version}"


def load_road_config(path: Path) -> RoadNetworkConfig:
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise TypeError("road config must be a mapping")
    return RoadNetworkConfig.model_validate(raw)
