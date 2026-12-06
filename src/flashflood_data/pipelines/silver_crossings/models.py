"""Crossing input, output and provenance contracts."""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict

from flashflood_data.shared.spark.models import PinnedSnapshot

ROAD_INPUT = "silver.dim_road_edge"
RIVER_INPUT = "silver.dim_river_reach"
BASIN_INPUT = "silver.dim_basin"
OSM_INPUT = "bronze.osm_feature_raw"
INPUTS = (ROAD_INPUT, RIVER_INPUT, BASIN_INPUT)
OUTPUT = "silver.river_crossing"

INPUT_FIELDS = {
    ROAD_INPUT: {
        "road_edge_id": "string",
        "road_version": "string",
        "geometry_wkb": "binary",
        "crs": "string",
        "bridge": "boolean",
        "tunnel": "boolean",
        "ford": "boolean",
        "osm_layer": "string",
        "osm_way_id": "long",
        "source_object_id": "string",
    },
    RIVER_INPUT: {
        "river_reach_id": "string",
        "river_version": "string",
        "geometry_wkb": "binary",
        "crs": "string",
    },
    BASIN_INPUT: {
        "basin_id": "string",
        "basin_version": "string",
        "geometry_wkb": "binary",
        "crs": "string",
        "valid_to": "timestamp",
    },
    OSM_INPUT: {
        "osm_type": "string",
        "osm_id": "string",
        "object_id": "string",
        "tags_json": "string",
        "geometry_wkb": "binary",
        "crs": "string",
        "quality_status": "string",
    },
}
VERSION_FIELDS = {
    ROAD_INPUT: "road_version",
    RIVER_INPUT: "river_version",
    BASIN_INPUT: "basin_version",
}


def validate_input_schema(table: str, actual: Mapping[str, str]) -> None:
    expected = INPUT_FIELDS[table]
    missing = sorted(expected.keys() - actual.keys())
    mismatched = [
        f"{name} (expected {kind}, got {actual[name]})"
        for name, kind in expected.items()
        if name in actual and actual[name] != kind
    ]
    if missing or mismatched:
        raise ValueError(
            f"Crossing input {table} schema missing {missing}, wrong types {mismatched}"
        )


@dataclass(frozen=True)
class CrossingInputBundle:
    snapshots: tuple[PinnedSnapshot, ...]
    road_version: str
    river_version: str
    basin_version: str
    road_run_id: str
    river_run_id: str
    routing_aoi_version: str | None = None

    def __post_init__(self) -> None:
        by_name = {pin.table: pin for pin in self.snapshots}
        expected = (*INPUTS, OSM_INPUT) if OSM_INPUT in by_name else INPUTS
        if len(self.snapshots) != len(expected) or set(by_name) != set(expected):
            raise ValueError(
                "crossing build must pin Road edge, River reach and Basin exactly once "
                "and may pin Bronze OSM once"
            )
        identifiers = (
            self.road_version,
            self.river_version,
            self.basin_version,
            self.road_run_id,
            self.river_run_id,
        )
        if any(
            not isinstance(value, str) or not value or value.strip() != value
            for value in identifiers
        ):
            raise ValueError("crossing input versions and audit run IDs must be nonempty strings")
        if self.routing_aoi_version is not None and (
            not isinstance(self.routing_aoi_version, str)
            or not re.fullmatch(r"routing-[0-9a-f]{64}", self.routing_aoi_version)
        ):
            raise ValueError("invalid audited Road routing AOI version")
        object.__setattr__(self, "snapshots", tuple(by_name[name] for name in expected))

    @classmethod
    def from_document(cls, value: Mapping[str, Any]) -> CrossingInputBundle:
        values = dict(value)
        values["snapshots"] = tuple(PinnedSnapshot(**pin) for pin in values["snapshots"])
        return cls(**values)


class CrossingRow(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, allow_inf_nan=False)

    crossing_id: str
    road_edge_id: str
    road_version: str
    river_reach_id: str | None
    river_version: str
    crossing_type: Literal["bridge", "ford", "unknown"]
    geometry_wkb: bytes
    crs: Literal["EPSG:4326"]
    deck_height_m: float | None = None
    geometry_processing_version: str
    quality_status: Literal["passed", "warning"]
    waterway_osm_id: str | None = None
    waterway_object_id: str | None = None


OUTPUT_COLUMNS = tuple(CrossingRow.model_fields)
