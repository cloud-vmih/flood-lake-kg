"""Immutable records matching the two Silver facilities table contracts."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

_UTC = timezone.utc  # noqa: UP017 - Spark image currently uses Python 3.10


class ImmutableModel(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, hide_input_in_errors=True)


class FacilityRow(ImmutableModel):
    facility_id: str
    facility_version: str
    facility_type: str
    name: str | None = None
    geometry_wkb: bytes
    crs: str
    capacity: int | None = Field(default=None, ge=0)
    criticality_level: int | None = Field(default=None, ge=1)
    source_object_id: str
    valid_from: datetime
    valid_to: datetime | None = None
    is_current: bool

    @field_validator("facility_id", "facility_version", "facility_type", "crs", "source_object_id")
    @classmethod
    def require_identity(cls, value: str) -> str:
        normalized = value.strip()
        if not normalized:
            raise ValueError("facility identity and provenance fields must not be empty")
        return normalized

    @field_validator("geometry_wkb")
    @classmethod
    def require_geometry(cls, value: bytes) -> bytes:
        if not value:
            raise ValueError("facility geometry_wkb must not be empty")
        return value

    @field_validator("valid_from", "valid_to")
    @classmethod
    def require_utc(cls, value: datetime | None) -> datetime | None:
        if value is not None and (value.tzinfo is None or value.utcoffset() != _UTC.utcoffset(value)):
            raise ValueError("facility validity timestamps must use timezone-aware UTC")
        return value

    @model_validator(mode="after")
    def valid_range(self) -> FacilityRow:
        if self.valid_to is not None and self.valid_to <= self.valid_from:
            raise ValueError("valid_to must be later than valid_from")
        return self


class FacilityBasinRow(ImmutableModel):
    facility_id: str
    facility_version: str
    basin_id: str
    basin_version: str
    geometry_processing_version: str
    spatial_relation: Literal["within", "intersects", "near"]
    distance_to_stream_m: float | None = Field(default=None, ge=0)
    distance_to_outlet_m: float | None = Field(default=None, ge=0)
    quality_status: Literal["passed", "warning"]

    @field_validator(
        "facility_id", "facility_version", "basin_id", "basin_version",
        "geometry_processing_version",
    )
    @classmethod
    def require_identity(cls, value: str) -> str:
        normalized = value.strip()
        if not normalized:
            raise ValueError("facility-basin identity fields must not be empty")
        return normalized


class FacilityFrames(ImmutableModel):
    """Spark DataFrames returned by the facility normalization and basin link stages."""

    facilities: object
    relations: object
