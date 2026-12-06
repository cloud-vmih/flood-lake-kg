"""Bounded requests and identity helpers for the retrospective Gold assessment."""

import hashlib
import json
from datetime import datetime, timedelta, timezone
from typing import Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, field_validator, model_validator

_UTC = timezone.utc  # noqa: UP017 - Spark also uses this module on Python 3.10.
HOUR = timedelta(hours=1)
WINDOW_HOURS = 3
JOB = "gold_basin_flood_assessment"
OUTPUT = "gold.basin_flood_assessment"
BASIN = "silver.dim_basin"
WEATHER = "silver.basin_weather_value"
CURVE_NUMBER = "silver.basin_curve_number"
INPUTS = (BASIN, WEATHER, CURVE_NUMBER)
STAGING_NAMESPACE = "gold-basin-assessment"


def canonical(document):
    return json.dumps(document, sort_keys=True, separators=(",", ":"), allow_nan=False)


def digest(document):
    return hashlib.sha256(canonical(document).encode()).hexdigest()


class AssessmentRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, validate_default=True)

    start: AwareDatetime
    end: AwareDatetime
    as_of_time: AwareDatetime
    warmup_start: AwareDatetime | None = None
    run_mode: Literal["retrospective"] = "retrospective"
    basin_version: str | None = None
    cn_build_version: str | None = None
    basin_ids: tuple[str, ...] | None = None
    weather_snapshot_id: int | None = None

    @field_validator("start", "end", "warmup_start", "as_of_time")
    @classmethod
    def normalize_utc(cls, value):
        return None if value is None else value.astimezone(_UTC)

    @model_validator(mode="after")
    def validate_bounds(self):
        if self.warmup_start is None:
            object.__setattr__(self, "warmup_start", self.start - 48 * HOUR)
        for stamp in (self.start, self.end, self.warmup_start):
            if stamp.minute or stamp.second or stamp.microsecond:
                raise ValueError("target and warm-up bounds must be aligned to the UTC hour")
        if not self.start < self.end <= self.start + 72 * HOUR:
            raise ValueError("request requires between 1 and 72 hourly targets")
        if not self.start - 168 * HOUR <= self.warmup_start <= self.start - WINDOW_HOURS * HOUR:
            raise ValueError("warm-up must precede the first target by 3 to 168 hours")
        if self.as_of_time < self.end:
            raise ValueError("retrospective as-of must be at or after end")
        if self.basin_ids is not None and (
            not self.basin_ids
            or len(self.basin_ids) != len(set(self.basin_ids))
            or any(not value.isdecimal() for value in self.basin_ids)
        ):
            raise ValueError("basin_ids must contain unique decimal basin IDs")
        if self.weather_snapshot_id is not None and self.weather_snapshot_id < 1:
            raise ValueError("weather_snapshot_id must be positive")
        return self

    @property
    def targets(self) -> tuple[datetime, ...]:
        return tuple(self.start + index * HOUR for index in range((self.end - self.start) // HOUR))
