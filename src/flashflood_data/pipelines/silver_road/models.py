"""Road record contracts shared by topology, publishing and schema checks."""

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field


class _RoadRow(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, allow_inf_nan=False)


class RoadNodeRow(_RoadRow):
    road_node_id: str
    road_version: str
    osm_node_id: int | None = None
    geometry_wkb: bytes
    crs: Literal["EPSG:4326"]
    elevation_m: float | None = None
    node_type: Literal["junction", "endpoint", "access_point"]
    source_object_id: str


class RoadEdgeRow(_RoadRow):
    road_edge_id: str
    road_version: str
    from_node_id: str
    to_node_id: str
    osm_way_id: int | None = None
    geometry_wkb: bytes
    crs: Literal["EPSG:4326"]
    length_m: float = Field(gt=0)
    base_travel_time_s: float | None = Field(default=None, gt=0)
    oneway: bool
    highway_class: str | None = None
    surface: str | None = None
    bridge: bool | None = None
    tunnel: bool | None = None
    ford: bool | None = None
    osm_layer: str | None = None
    source_object_id: str


class RoadBasinRow(_RoadRow):
    road_edge_id: str
    road_version: str
    basin_id: str
    basin_version: str
    geometry_processing_version: str
    length_inside_m: float = Field(gt=0)
    intersection_ratio: float = Field(gt=0)
    quality_status: Literal["passed", "warning"]


NODE_COLUMNS = tuple(RoadNodeRow.model_fields)
EDGE_COLUMNS = tuple(RoadEdgeRow.model_fields)
BASIN_COLUMNS = tuple(RoadBasinRow.model_fields)
NODE_KEYS = ("road_node_id", "road_version")
EDGE_KEYS = ("road_edge_id", "road_version")
BASIN_KEYS = (
    "road_edge_id",
    "road_version",
    "basin_id",
    "basin_version",
    "geometry_processing_version",
)
