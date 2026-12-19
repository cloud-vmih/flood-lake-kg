"""Bounded requests and identity helpers for Gold assessments."""

import hashlib
import json
from datetime import datetime, timedelta, timezone
from typing import Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, field_validator, model_validator

from flashflood_data.shared.basin_scope import (
    assessment_scope_id as assessment_scope_id,  # noqa: PLC0414
)

_UTC = timezone.utc  # noqa: UP017 - Spark also uses this module on Python 3.10.
HOUR = timedelta(hours=1)
WINDOW_HOURS = 3
WARMUP_HOURS = 48
LIVE_LOOKBACK_HOURS = 24
LIVE_DEADLINE = timedelta(minutes=15)
JOB = "gold_basin_flood_assessment"
OUTPUT = "gold.basin_flood_assessment"
BASIN = "silver.dim_basin"
WEATHER = "silver.basin_weather_value"
CURVE_NUMBER = "silver.basin_curve_number"
REFERENCE = "gold.basin_scs_cn_reference"
REFERENCE_JOB = "gold_basin_scs_cn_reference"
INPUTS = (BASIN, WEATHER, CURVE_NUMBER)
STAGING_NAMESPACE = "gold-basin-assessment"
ASSESSMENT_SIGNALS = ("rainfall_mm", "excess_rainfall_mm", "runoff_mm")


def has_complete_signals(row):
    """Check physical inputs independently of the classification thresholds."""
    return all(row[name] is not None for name in ASSESSMENT_SIGNALS)


def canonical(document):
    return json.dumps(document, sort_keys=True, separators=(",", ":"), allow_nan=False)


def digest(document):
    return hashlib.sha256(canonical(document).encode()).hexdigest()


def live_targets(as_of_time, changes=None, *, allow_pdir_now_fallback=False, max_window_hours=6):
    from flashflood_data.pipelines.gold_basin_flood_assessment.inputs import operational_sources
    from flashflood_data.pipelines.gold_basin_flood_assessment.runoff import GFS_SURFACE

    if as_of_time.utcoffset() is None:
        raise ValueError("Gold live as-of must be timezone aware")
    due = (as_of_time.astimezone(_UTC) - LIVE_DEADLINE).replace(
        minute=0, second=0, microsecond=0,
    )
    if changes is None:
        return (due,)

    earliest = due - (LIVE_LOOKBACK_HOURS - 1) * HOUR
    warmup_start = earliest - WARMUP_HOURS * HOUR
    sources = {source[:2] for source in operational_sources(allow_pdir_now_fallback)}
    affected_rain = []
    runoff_targets = set()
    for change in changes:
        source = (change.get("source_id"), change.get("source_product"))
        if source not in sources:
            continue
        for value in change.get("valid_times", ()):
            # Silver writes UTC strings, including the trailing Z on Python 3.10.
            stamp = datetime.fromisoformat(value.replace("Z", "+00:00"))  # noqa: FURB162
            if stamp.utcoffset() is None:
                raise ValueError("Silver weather event valid time must be timezone aware")
            stamp = stamp.astimezone(_UTC)
            if (
                warmup_start < stamp <= due
                and not (stamp.minute or stamp.second or stamp.microsecond)
            ):
                if source == GFS_SURFACE:
                    runoff_targets.update(
                        stamp + offset * HOUR for offset in range(max_window_hours)
                        if earliest <= stamp + offset * HOUR <= due
                    )
                else:
                    affected_rain.append(stamp)
    if affected_rain:
        start = max(earliest, min(affected_rain))
        runoff_targets.update(start + index * HOUR for index in range(1 + (due - start) // HOUR))
    return tuple(sorted(runoff_targets))


SIMULATION_POLICY = "live-simulation-v1"


class SimulationFrameRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    run_mode: Literal["simulation"]
    simulation_id: str = Field(pattern=r"^sim-[a-f0-9]{32}$")
    sequence: int = Field(strict=True, ge=1)
    revision: str = Field(pattern=r"^[a-f0-9]{64}$")

    def receipt_key(self, phase: str) -> str:
        return f"floodlake:sim:v1:{{{self.simulation_id}}}:{phase}:{self.sequence}:{self.revision}"


class SimulationAssessmentRequest(SimulationFrameRequest):
    target_time: AwareDatetime
    as_of_time: AwareDatetime
    graph_version: str = Field(min_length=1)

    @field_validator("target_time", "as_of_time")
    @classmethod
    def normalize_utc(cls, value):
        return value.astimezone(_UTC)

    @property
    def targets(self):
        if self.target_time.minute or self.target_time.second or self.target_time.microsecond:
            raise ValueError("Simulation target must be aligned to the UTC hour")
        return (self.target_time,)


class AssessmentRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, validate_default=True)

    start: AwareDatetime
    end: AwareDatetime
    as_of_time: AwareDatetime
    warmup_start: AwareDatetime | None = None
    run_mode: Literal["retrospective", "operational"] = "retrospective"
    basin_version: str | None = None
    cn_build_version: str | None = None
    basin_ids: tuple[str, ...] | None = None
    weather_snapshot_id: int | None = None
    reference_set_id: str | None = Field(default=None, min_length=1)

    @field_validator("start", "end", "warmup_start", "as_of_time")
    @classmethod
    def normalize_utc(cls, value):
        return None if value is None else value.astimezone(_UTC)

    @model_validator(mode="after")
    def validate_bounds(self):
        if self.warmup_start is None:
            object.__setattr__(self, "warmup_start", self.start - WARMUP_HOURS * HOUR)
        for stamp in (self.start, self.end, self.warmup_start):
            if stamp.minute or stamp.second or stamp.microsecond:
                raise ValueError("target and warm-up bounds must be aligned to the UTC hour")
        if not self.start < self.end <= self.start + 72 * HOUR:
            raise ValueError("request requires between 1 and 72 hourly targets")
        if not self.start - 168 * HOUR <= self.warmup_start <= self.start - WINDOW_HOURS * HOUR:
            raise ValueError("warm-up must precede the first target by 3 to 168 hours")
        if self.run_mode == "retrospective" and self.as_of_time < self.end:
            raise ValueError("retrospective as-of must be at or after end")
        if self.run_mode == "operational" and self.as_of_time < self.end - HOUR:
            raise ValueError("operational as-of must be at or after the last target")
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
