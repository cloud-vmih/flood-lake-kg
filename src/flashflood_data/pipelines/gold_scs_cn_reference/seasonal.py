"""Validate and translate a frozen seasonal study into immutable Gold rows."""

import csv
import json
from dataclasses import dataclass
from datetime import datetime, timezone
from hashlib import sha256
from math import isclose
from pathlib import Path
from typing import Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, field_validator, model_validator

from flashflood_data.pipelines.gold_basin_flood_assessment.config import AssessmentConfig
from flashflood_data.pipelines.gold_basin_flood_assessment.inputs import ERA5_LAND
from flashflood_data.pipelines.gold_basin_flood_assessment.models import (
    BASIN,
    CURVE_NUMBER,
    WEATHER,
    canonical,
    digest,
)
from flashflood_data.pipelines.gold_basin_flood_assessment.policy_a import ThresholdQualityGate
from flashflood_data.pipelines.gold_scs_cn_reference.models import (
    HOUR,
    RAIN_KIND,
    RAIN_WINDOWS,
    SEASONAL_EXCESS_KIND,
    SEASONAL_GROUP,
    SEASONAL_KIND,
    SEASONAL_MONTHS,
    SEASONAL_RUNOFF_KIND,
    SEASONAL_SOURCE_POLICY,
    VIETNAM,
)

_UTC = timezone.utc  # noqa: UP017 - compatible with Python 3.10.
_SELECTION = "season-selection.json"
_FROZEN = "season-frozen-thresholds.json"
_STATISTICS = "season-thresholds-by-basin.csv"
_VARIANTS = {
    **{f"rainfall_{window}h": {"rainfall": (RAIN_KIND, window, 0.99)} for window in RAIN_WINDOWS},
    "policy_a_3h": {"excess": (SEASONAL_EXCESS_KIND, 3, 0.95), "runoff": (SEASONAL_RUNOFF_KIND, 3, 0.95)},
}


class StudyContext(BaseModel):
    model_config = ConfigDict(extra="ignore", frozen=True)

    config: AssessmentConfig
    cn_mode: Literal["cn_ii"]
    configuration_id: str = Field(min_length=1)
    basin_version: str = Field(min_length=1)
    cn_build_version: str = Field(min_length=1)
    weather_snapshot: int = Field(gt=0, strict=True)
    basin_snapshot: int = Field(gt=0, strict=True)
    cn_snapshot: int = Field(gt=0, strict=True)
    as_of_time: AwareDatetime

    @model_validator(mode="after")
    def validate_config(self):
        if self.config.moisture_enabled or self.config.window_hours != RAIN_WINDOWS:
            raise ValueError("seasonal references require fixed CN-II and the 1h, 3h and 6h windows")
        if self.config.retrospective_dry_gap is None:
            raise ValueError("seasonal references require the replay's retrospective dry-gap policy")
        return self

    @property
    def pins(self):
        return {BASIN: self.basin_snapshot, CURVE_NUMBER: self.cn_snapshot, WEATHER: self.weather_snapshot}


class FrozenThreshold(BaseModel):
    model_config = ConfigDict(extra="ignore", frozen=True)

    season_group: Literal["06-09"]
    basin_id: str = Field(min_length=1)
    source_profile: tuple[tuple[str, str, str], ...] = Field(min_length=1)
    signal: Literal["rainfall", "excess", "runoff"]
    value_mm: float = Field(allow_inf_nan=False)
    eligible: bool
    stable_within_factor_two: bool

    @field_validator("source_profile", mode="before")
    @classmethod
    def parse_profile(cls, value):
        return json.loads(value) if isinstance(value, str) else value

    @field_validator("source_profile")
    @classmethod
    def exact_era5_profile(cls, profile):
        if len(profile) != len(set(profile)) or any(
            (source, product) != ERA5_LAND or not grid.strip() for source, product, grid in profile
        ):
            raise ValueError("seasonal thresholds require exact ERA5-Land source profiles")
        return tuple(sorted(profile))

    @property
    def key(self):
        return self.basin_id, self.signal, self.source_profile


class ThresholdStatistic(FrozenThreshold):
    product: Literal["rainfall", "policy_a"]
    window_hours: Literal[1, 3, 6]
    quantile: Literal[0.95, 0.99]
    sample_count: int = Field(gt=0)
    independent_storm_count: int = Field(ge=0)
    tail_sample_count: int = Field(ge=0)
    tail_storm_count: int = Field(ge=0)
    tied_threshold_samples: int = Field(ge=0)
    reference_coverage_fraction: float = Field(gt=0, le=1, allow_inf_nan=False)
    reference_failures: str

    @field_validator("window_hours", "quantile", mode="before")
    @classmethod
    def parse_csv_number(cls, value, info):
        return int(value) if info.field_name == "window_hours" else float(value)

    @property
    def variant(self):
        return f"{self.product}_{self.window_hours}h"

    @property
    def metric(self):
        return _VARIANTS[self.variant][self.signal]

    def validate_qualification(self, expected, gate, minimum_tail_storms):
        if self.quantile != self.metric[2] or not 0 < self.sample_count <= expected:
            raise ValueError("seasonal reference sample count or quantile is outside its domain")
        if (
            max(self.independent_storm_count, self.tail_sample_count, self.tied_threshold_samples) > self.sample_count
            or self.tail_storm_count > min(self.tail_sample_count, self.independent_storm_count)
            or not isclose(self.reference_coverage_fraction, self.sample_count / expected, abs_tol=1e-12)
        ):
            raise ValueError("inconsistent seasonal reference sample diagnostics")
        failures = {
            code for code, failed in (
                ("NONPOSITIVE_THRESHOLD", self.value_mm <= 0),
                ("INSUFFICIENT_WINDOWS", self.sample_count < gate.minimum_samples),
                ("INSUFFICIENT_STORMS", self.independent_storm_count < gate.minimum_independent_storms),
                ("INSUFFICIENT_TAIL_WINDOWS", self.tail_sample_count < gate.minimum_tail_samples),
                ("INSUFFICIENT_TAIL_STORMS", self.tail_storm_count < minimum_tail_storms),
                ("LOW_REFERENCE_COVERAGE", self.reference_coverage_fraction < gate.minimum_coverage_fraction),
            ) if failed
        }
        if self.eligible != (not failures) or failures != set(filter(None, self.reference_failures.split("|"))):
            raise ValueError("seasonal reference sample diagnostics disagree with eligibility")


@dataclass(frozen=True)
class SeasonalStudy:
    context: StudyContext
    artifact_sha256: str
    file_sha256: dict[str, str]
    selection_digest: str
    years: tuple[int, ...]
    calibration_year: int
    holdout_year: int
    periods: tuple[tuple[datetime, datetime], ...]
    quality_gate: ThresholdQualityGate
    minimum_tail_storms: int
    statistics: tuple[ThresholdStatistic, ...]

    @property
    def expected_hours(self):
        return sum((end - start) // HOUR for start, end in self.periods)

    @property
    def selection_end(self):
        return _study_period(self.calibration_year)[1]

    @property
    def metadata(self):
        return {
            "reference_set_kind": SEASONAL_KIND, "validation_status": "experimental",
            "run_mode": "retrospective", "season_group": SEASONAL_GROUP, "timezone": "Asia/Ho_Chi_Minh",
            "reference_periods": [[start.isoformat(), end.isoformat()] for start, end in self.periods],
            "reference_start": self.periods[0][0].isoformat(), "reference_end": self.periods[-1][1].isoformat(),
            "selection_end": self.selection_end.isoformat(),
            "as_of_time": self.context.as_of_time.astimezone(_UTC).isoformat(),
            "basin_version": self.context.basin_version, "cn_build_version": self.context.cn_build_version,
            "cn_mode": self.context.cn_mode, "fit_configuration_id": self.context.configuration_id,
            "fit_config": self.context.config.for_assessment("retrospective"),
            "rain_source_policy_id": SEASONAL_SOURCE_POLICY,
            "artifact_sha256": self.artifact_sha256, "artifact_file_sha256": self.file_sha256,
            "selection_digest": self.selection_digest,
            "reference_years": list(self.years), "calibration_year": self.calibration_year,
            "holdout_year": self.holdout_year,
            "quality_gate": self.quality_gate.model_dump(),
            "minimum_tail_storms": self.minimum_tail_storms,
        }

    def rows(self, reference_set_id):
        for item in self.statistics:
            kind, window, quantile = item.metric
            profile = canonical(item.source_profile)
            yield {
                "reference_id": "ref-" + digest([reference_set_id, item.basin_id, kind, window, SEASONAL_GROUP, profile]),
                "reference_set_id": reference_set_id, "basin_id": item.basin_id,
                "basin_version": self.context.basin_version, "reference_kind": kind, "window_hours": window,
                "season": SEASONAL_GROUP, "run_mode": "retrospective", "rain_source_policy_id": SEASONAL_SOURCE_POLICY,
                "reference_start": self.periods[0][0], "reference_end": self.periods[-1][1],
                "selection_end": self.selection_end,
                "as_of_time": self.context.as_of_time.astimezone(_UTC), "weather_snapshot_id": self.context.weather_snapshot,
                "minimum_weather_coverage": self.context.config.minimum_weather_coverage,
                "minimum_reference_coverage": self.quality_gate.minimum_coverage_fraction,
                "minimum_samples": self.quality_gate.minimum_samples, "sample_count": item.sample_count,
                "expected_count": self.expected_hours, "coverage_fraction": item.reference_coverage_fraction,
                "p99_mm": item.value_mm if item.eligible and quantile == 0.99 else None,
                "p95_mm": item.value_mm if item.eligible and quantile == 0.95 else None,
                "quality_status": "passed" if item.eligible else "warning",
                "pipeline_run_id": reference_set_id, "source_profile_json": profile,
                "reference_set_kind": SEASONAL_KIND, "artifact_sha256": self.artifact_sha256,
                "cn_build_version": self.context.cn_build_version if kind == SEASONAL_EXCESS_KIND else None,
                "independent_storm_count": item.independent_storm_count, "tail_sample_count": item.tail_sample_count,
                "tail_storm_count": item.tail_storm_count, "stable_within_factor_two": item.stable_within_factor_two,
                "quality_flags_json": canonical(list(filter(None, item.reference_failures.split("|")))),
            }


def _artifact_files(directory):
    files = {name: (directory / name).read_bytes() for name in (_SELECTION, _FROZEN, _STATISTICS)}
    hashes = {name: sha256(payload).hexdigest() for name, payload in files.items()}
    return files, hashes


def artifact_digest(directory: Path) -> str:
    """Hash the three study files as a canonical map of file names to SHA-256 values."""
    return digest(_artifact_files(directory)[1])


def study_path(root: Path, relative_dir: str) -> Path:
    directory = Path(relative_dir)
    resolved = (root / directory).resolve()
    if directory.is_absolute() or not resolved.is_relative_to(root.resolve()):
        raise ValueError("reference artifact_dir must be relative to the project root")
    return resolved


def _study_period(year):
    return tuple(datetime(year, month, 1, tzinfo=VIETNAM).astimezone(_UTC) for month in (6, 10))


def _confirmed_periods(selection, variants):
    years = tuple(selection["reference_years"])
    calibration, holdout = selection["calibration_year"], selection["holdout_year"]
    if not (
        len(years) >= 2 and all(type(year) is int for year in (*years, calibration, holdout))
        and (*years, calibration, holdout) == tuple(sorted({*years, calibration, holdout}))
    ):
        raise ValueError("seasonal study must separate reference, calibration and holdout years")
    for variant in variants:
        inputs = selection["inputs"][variant]
        if [item["year"] for item in inputs] != [*years, calibration]:
            raise ValueError("seasonal study input years differ from the selected fit and calibration years")
        for item in inputs:
            actual = tuple(
                datetime.fromisoformat(stamp.replace("Z", "+00:00"))  # noqa: FURB162 - Python 3.10 compatibility.
                for stamp in item["period"]
            )
            if actual != _study_period(item["year"]):
                raise ValueError("seasonal study must use complete local June–September periods")
    return years, tuple(_study_period(year) for year in years)


def load_study(directory: Path, approved_digest: str) -> SeasonalStudy:
    files, hashes = _artifact_files(directory)
    checksum = digest(hashes)
    if checksum != approved_digest:
        raise ValueError("seasonal study artifact digest differs from the approved digest")
    selection = json.loads(files[_SELECTION])
    selection_hash = selection.pop("selection_digest")
    frozen_doc = json.loads(files[_FROZEN])
    if digest(selection) != selection_hash or digest(frozen_doc) != selection["frozen_thresholds_digest"]:
        raise ValueError("seasonal study selection or frozen threshold digest is inconsistent")
    if (
        selection["status"] != "experimental" or selection["timezone"] != "Asia/Ho_Chi_Minh"
        or selection["groups"]["pooled"] != [list(SEASONAL_MONTHS)]
        or set(selection["choices"]) != set(_VARIANTS) or set(frozen_doc) != set(_VARIANTS)
        or any(choice["recommended_scheme"] != "pooled" or choice["technical_trial"] is not True
               for choice in selection["choices"].values())
    ):
        raise ValueError("seasonal reference publication requires the approved experimental pooled 06–09 study")
    context = StudyContext.model_validate(selection["context"])
    years, periods = _confirmed_periods(selection, _VARIANTS)
    if _study_period(selection["calibration_year"])[1] > context.as_of_time:
        raise ValueError("seasonal reference as-of precedes calibration")
    gate = ThresholdQualityGate.model_validate(selection["selection_gates"]["threshold_quality"])
    tail = selection["selection_gates"]["minimum_independent_tail_storms"]
    if type(tail) is not int or tail < 3:
        raise ValueError("seasonal reference requires at least three independent tail storms")
    expected = sum((end - start) // HOUR for start, end in periods)
    statistics = {}
    for row in csv.DictReader(files[_STATISTICS].decode("utf-8").splitlines()):
        if row["season_group"] != SEASONAL_GROUP:
            continue
        item = ThresholdStatistic.model_validate(row)
        if item.signal not in _VARIANTS.get(item.variant, {}):
            raise ValueError("unknown seasonal threshold product, window or signal")
        item.validate_qualification(expected, gate, tail)
        key = item.variant, item.key
        if key in statistics:
            raise ValueError("duplicate seasonal threshold statistic")
        statistics[key] = item
    frozen = {}
    for variant, records in frozen_doc.items():
        for record in records:
            item = FrozenThreshold.model_validate(record)
            key = variant, item.key
            if key in frozen or not item.eligible:
                raise ValueError("duplicate or ineligible frozen seasonal threshold")
            frozen[key] = item
    expected_frozen = {key: FrozenThreshold.model_validate(item.model_dump())
                       for key, item in statistics.items() if item.eligible}
    if not frozen or frozen != expected_frozen:
        raise ValueError("frozen seasonal thresholds disagree with the qualified study statistics")
    return SeasonalStudy(
        context, checksum, hashes, selection_hash, years, selection["calibration_year"], selection["holdout_year"],
        periods, gate, tail, tuple(statistics.values()),
    )
