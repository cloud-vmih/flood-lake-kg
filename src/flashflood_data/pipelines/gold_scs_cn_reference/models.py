"""Identity and time contracts of the manually fitted Gold reference sets."""

from datetime import datetime, timedelta, timezone
from typing import Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, field_validator, model_validator

JOB = "gold_basin_scs_cn_reference"
RAIN_KIND = "rain_p99"
SOIL_KIND = "soil_moisture_q33_q67"
RAIN_WINDOWS = (1, 3, 6)
SEASONS = ("DJF", "MAM", "JJA", "SON")
VIETNAM = timezone(timedelta(hours=7))
_UTC = timezone.utc  # noqa: UP017 - compatible with Spark workers running Python 3.10.
HOUR = timedelta(hours=1)
ALGORITHM_VERSION = "scs-cn-reference-percentiles-v1"
SEASONAL_ALGORITHM_VERSION = "scs-cn-reference-seasonal-v1"
SEASONAL_MODE = "publish_seasonal"
SEASONAL_KIND = "seasonal_era5_v1"
SEASONAL_GROUP = "06-09"
SEASONAL_MONTHS = (6, 7, 8, 9)
SEASONAL_EXCESS_KIND = "excess_p95"
SEASONAL_RUNOFF_KIND = "surface_runoff_p95"
SEASONAL_SOURCE_POLICY = "era5-land-exact-profile-v1"
LIVE_PDIR_MODE = "publish_live_pdir_trial"
LIVE_PDIR_KIND = "live_pdir_experimental_v1"
LIVE_PDIR_ALGORITHM_VERSION = "scs-cn-reference-live-pdir-v1"
LIVE_PDIR_SOURCE_POLICY = "pdir-now-exact-hourly-profile-v1"
POLICY_PATH = "config/quality/gold_basin_scs_cn_reference.yaml"


def season_for_month(month: int) -> str:
    return SEASONS[(month % 12) // 3]


def expected_samples(start: datetime, end: datetime) -> dict[tuple[str, int, str], int]:
    """Count complete rainfall windows and local seasonal hourly slots in [start, end)."""
    hours = int((end - start) / HOUR)
    counts = {(RAIN_KIND, window, "ALL"): max(0, hours - window) for window in RAIN_WINDOWS}
    counts.update(dict.fromkeys(((SOIL_KIND, 1, season) for season in SEASONS), 0))
    for offset in range(hours):
        season = season_for_month((start + offset * HOUR).astimezone(VIETNAM).month)
        counts[SOIL_KIND, 1, season] += 1
    return counts


class ReferenceRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    reference_start: AwareDatetime
    reference_end: AwareDatetime
    as_of_time: AwareDatetime
    run_mode: Literal["retrospective", "operational"] = "retrospective"
    basin_version: str | None = Field(None, min_length=1)
    weather_snapshot_id: int | None = Field(None, gt=0)
    minimum_rain_samples: int = Field(365, ge=2)
    minimum_moisture_samples: int = Field(90, ge=2)
    minimum_reference_coverage: float = Field(0.8, gt=0, le=1, allow_inf_nan=False)

    @field_validator("reference_start", "reference_end", "as_of_time")
    @classmethod
    def normalize_utc(cls, value):
        return value.astimezone(_UTC)

    @model_validator(mode="after")
    def validate_period(self):
        if not self.reference_start < self.reference_end <= self.as_of_time:
            raise ValueError("reference_start must precede reference_end no later than as_of_time")
        if any(value.minute or value.second or value.microsecond
               for value in (self.reference_start, self.reference_end)):
            raise ValueError("reference period must use hour-aligned UTC bounds")
        if self.reference_end - self.reference_start < (max(RAIN_WINDOWS) + 1) * HOUR:
            raise ValueError("reference period must contain at least one complete six-hour window")
        return self


class SeasonalPublishRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    mode: Literal["publish_seasonal"]
    artifact_dir: str = Field(default="dataset/lakehouse/staging/seasonal-threshold-study-repaired", min_length=1)
    artifact_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")


class LivePdirPublishRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    mode: Literal["publish_live_pdir_trial"]
    artifact_dir: str = Field(default="dataset/qa/weather_calibration/live-reference-20261216-5h", min_length=1)
