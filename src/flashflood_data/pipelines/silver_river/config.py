"""Credential-free, validated River Network configuration."""

from __future__ import annotations

import math
from pathlib import Path, PurePosixPath
from typing import Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

_FIELDS = {
    "river_reach_id": "HYRIV_ID",
    "next_down_id": "NEXT_DOWN",
    "stream_order": "ORD_STRA",
    "length_km": "LENGTH_KM",
}
_OPTIONAL_FIELDS = {"river_name": "NAME"}


class RiverOutputTables(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    reach: Literal["silver.dim_river_reach"]
    edge: Literal["silver.river_reach_edge"]
    basin: Literal["silver.river_basin"]


class RiverHydrologyConfig(BaseModel):
    """Explicit pilot domain and pinned kernel/matching policies; no silent calibration."""

    model_config = ConfigDict(extra="forbid", frozen=True)
    domain_id: str = Field(min_length=1)
    domain_bbox_wgs84: tuple[float, float, float, float]
    routing_policy: dict
    matching_policy: dict
    max_reaches: int = Field(default=2000, ge=1, le=10000)
    publish_enabled: bool = False
    approval_version: str | None = None

    @model_validator(mode="after")
    def validate_policies(self):
        from flashflood_data.pipelines.silver_river.hydraulics import HydraulicPolicy
        from flashflood_data.shared.geospatial.hydrology import RoutingPolicy

        x0, y0, x1, y1 = self.domain_bbox_wgs84
        if not all(math.isfinite(v) for v in self.domain_bbox_wgs84) or not (
            -180 <= x0 < x1 <= 180 and -90 <= y0 < y1 <= 90
        ):
            raise ValueError("hydrology domain must be a finite WGS84 bbox")
        if not self.routing_policy or not self.matching_policy:
            raise ValueError("explicit routing and matching policy are required")
        RoutingPolicy(**self.routing_policy)
        HydraulicPolicy(**self.matching_policy)
        if self.publish_enabled and not (self.approval_version or "").strip():
            raise ValueError("hydrology publication requires reviewed approval_version")
        return self


class RiverNetworkConfig(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    pipeline_id: Literal["silver_river_network"]
    source_id: Literal["hydrorivers_v10"]
    input_table: Literal["bronze.river_reach_raw"]
    basin_table: Literal["silver.dim_basin"]
    source_object_table: Literal["meta.source_objects"]
    dem_table: Literal["bronze.raster_coverage"]
    dem_source_id: Literal["cop_dem_glo30_2024_1"]
    dem_band: int = Field(default=1, ge=1)
    dem_sampling_partitions: int = Field(default=2, ge=1, le=16)
    dem_sampling_version: str
    output_tables: RiverOutputTables
    target_crs: Literal["EPSG:4326"]
    measurement_crs: Literal["EPSG:32648"]
    transform_version: str
    topology_version: str
    geometry_processing_version: str
    revision_policy_version: str
    contract_version: str
    quality_policy_path: str
    field_map: dict[str, str]
    snap_tolerance_m: float = 30.0
    hydraulic_method: Literal["endpoint_pixel", "dem_d8_topology_snap_v1"] = "endpoint_pixel"
    hydrology: RiverHydrologyConfig | None = None

    @model_validator(mode="after")
    def require_hydrology(self):
        if self.hydraulic_method != "endpoint_pixel" and self.hydrology is None:
            raise ValueError("hydrologic sampling requires explicit domain and policies")
        if self.hydrology is not None:
            from pyproj import CRS

            if CRS.from_user_input(
                self.hydrology.matching_policy.get("source_crs", "EPSG:4326")
            ) != CRS.from_user_input(self.target_crs):
                raise ValueError("matcher source_crs must equal normalized geometry CRS")
        return self

    @field_validator(
        "transform_version",
        "topology_version",
        "geometry_processing_version",
        "revision_policy_version",
        "dem_sampling_version",
        "contract_version",
    )
    @classmethod
    def nonempty(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("river versions must not be empty")
        return value.strip()

    @field_validator("field_map")
    @classmethod
    def fixed_fields(cls, value: dict[str, str]) -> dict[str, str]:
        if any(value.get(k) != v for k, v in _FIELDS.items()) or any(
            k not in _FIELDS and _OPTIONAL_FIELDS.get(k) != v for k, v in value.items()
        ):
            raise ValueError("river field_map must use the approved provider fields")
        return value

    @field_validator("snap_tolerance_m")
    @classmethod
    def positive_tolerance(cls, value: float) -> float:
        if not math.isfinite(value) or value <= 0:
            raise ValueError("snap_tolerance_m must be finite and positive")
        return value

    @field_validator("quality_policy_path")
    @classmethod
    def relative_policy(cls, value: str) -> str:
        path = PurePosixPath(value)
        if path.is_absolute() or ".." in path.parts or path.suffix != ".yaml":
            raise ValueError("quality_policy_path must be repository-relative YAML")
        return value

    @property
    def algorithm_version(self) -> str:
        base = (
            f"{self.transform_version}:{self.topology_version}:"
            f"{self.geometry_processing_version}:{self.revision_policy_version}:{self.dem_sampling_version}:"
            "river-data-version-v1:osm-attribution-v1:basin-scope-v1"
        )
        return (
            base
            if self.hydraulic_method == "endpoint_pixel"
            else base
            + ":dem_d8_topology_snap_v1:millimetre_rounding_v1:path_length_ratio_v1:split_confluence_v1"
        )


def load_river_config(path: Path) -> RiverNetworkConfig:
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise TypeError("river config must be a mapping")
    return RiverNetworkConfig.model_validate(raw)
