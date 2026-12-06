"""Exact business records and compact graph diagnostics; no Spark import."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field


class _Row(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class RiverReachRow(_Row):
    river_reach_id: str
    river_version: str
    geometry_wkb: bytes
    crs: Literal["EPSG:4326"]
    hydrorivers_id: str | None = None
    osm_way_id: str | None = None
    river_name: str | None = None
    stream_order: int | None = None
    length_km: float = Field(gt=0)
    upstream_node_id: str | None = None
    downstream_node_id: str | None = None
    source_object_id: str


class RiverReachEdgeRow(_Row):
    river_version: str
    upstream_reach_id: str
    downstream_reach_id: str | None = None
    topology_version: str
    length_km: float | None = None
    elevation_drop_m: float | None = None
    channel_slope_m_m: float | None = None
    dem_path_length_m: float | None = None
    hydraulic_method: str | None = None
    hydraulic_quality_status: Literal["passed", "warning", "unavailable"] | None = None
    hydraulic_reason_code: str | None = None
    hydrology_artifact_id: str | None = None
    quality_status: Literal["passed", "warning"]


class RiverBasinRow(_Row):
    river_reach_id: str
    river_version: str
    basin_id: str
    basin_version: str
    geometry_processing_version: str
    length_inside_km: float = Field(ge=0)
    intersection_ratio: float = Field(ge=0, le=1)
    spatial_relation: Literal["within", "intersects", "touches"]
    quality_status: Literal["passed", "warning"]


@dataclass(frozen=True)
class RiverTopologyReport:
    reach_count: int = 0
    internal_edge_count: int = 0
    external_reach_ids: tuple[str, ...] = ()
    terminal_reach_ids: tuple[str, ...] = ()
    missing_link_reach_ids: tuple[str, ...] = ()
    topological_order: tuple[str, ...] = ()
    cycle_reach_ids: tuple[str, ...] = ()
    duplicate_reach_ids: tuple[str, ...] = ()
    rejected_target_ids: tuple[str, ...] = ()
