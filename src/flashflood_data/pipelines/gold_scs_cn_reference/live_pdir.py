"""Translate the frozen PDIR Live policy evidence into auditable Gold references."""

import json
from dataclasses import dataclass
from datetime import datetime
from hashlib import sha256
from math import isclose
from pathlib import Path

from pydantic import BaseModel, ConfigDict, Field

from flashflood_data.live.threshold_policy import REFERENCE_PATH, validate_reference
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
    LIVE_PDIR_KIND,
    LIVE_PDIR_SOURCE_POLICY,
    RAIN_KIND,
    RAIN_WINDOWS,
    SEASONAL_EXCESS_KIND,
    SEASONAL_GROUP,
    SEASONAL_MONTHS,
)
from flashflood_data.pipelines.gold_scs_cn_reference.seasonal import _study_period
from flashflood_data.shared.basin_scope import assessment_scope_id

_METRICS = {
    **{f"rain_{hours}h_mm": (RAIN_KIND, hours, 0.99) for hours in RAIN_WINDOWS},
    "excess_3h_mm": (SEASONAL_EXCESS_KIND, 3, 0.95),
}


class PdirStatistic(BaseModel):
    model_config = ConfigDict(extra="ignore", frozen=True)

    basin_id: str = Field(min_length=1)
    signal: str
    source_id: str
    source_product: str
    source_grid_version: str
    window_hours: int
    quantile: float
    candidate_mm: float | None = Field(gt=0, allow_inf_nan=False)
    fit_sample_count: int = Field(ge=0, strict=True)
    fit_independent_storm_count: int | None = Field(None, ge=0, strict=True)
    fit_tail_sample_count: int | None = Field(None, ge=0, strict=True)
    fit_tail_storm_count: int | None = Field(None, ge=0, strict=True)
    fit_reference_coverage_fraction: float = Field(0, ge=0, le=1)
    fit_coverage_by_year: dict[int, float]
    fit_eligible: bool = False
    stable_across_fit_seasons: bool = False

    def quality_flags(self, expected_hours, years, gate, minimum_tail_storms):
        if (set(self.fit_coverage_by_year) != set(years)
                or not all(0 <= value <= 1 for value in self.fit_coverage_by_year.values())
                or not isclose(self.fit_sample_count / expected_hours, self.fit_reference_coverage_fraction)
                or not isclose(sum(self.fit_coverage_by_year.values()) / len(years),
                               self.fit_reference_coverage_fraction)
                or max(self.fit_independent_storm_count or 0, self.fit_tail_sample_count or 0)
                > self.fit_sample_count
                or (self.fit_tail_storm_count or 0) > min(self.fit_tail_sample_count or 0,
                                                         self.fit_independent_storm_count or 0)):
            raise ValueError("PDIR reference sample diagnostics disagree with the fitted seasons")
        flags = [
            code for code, failed in (
                ("FIT_QUALITY_GATE_FAILED", not self.fit_eligible),
                ("UNSTABLE_FIT_SEASONS", not self.stable_across_fit_seasons),
                ("LOW_SEASONAL_COVERAGE",
                 min(self.fit_coverage_by_year.values()) < gate.minimum_coverage_fraction),
            ) if failed
        ]
        if self.candidate_mm is not None and (
            flags or self.fit_sample_count < gate.minimum_samples
            or (self.fit_independent_storm_count or 0) < gate.minimum_independent_storms
            or (self.fit_tail_sample_count or 0) < gate.minimum_tail_samples
            or (self.fit_tail_storm_count or 0) < minimum_tail_storms
        ):
            raise ValueError("PDIR threshold fails eligibility in its archived fit")
        if self.candidate_mm is None and not flags:
            raise ValueError("PDIR threshold is missing despite passing its fit gates")
        return flags


@dataclass(frozen=True)
class LivePdirStudy:
    reference: dict
    fit: dict
    receipt: dict
    hashes: dict
    periods: tuple[tuple[datetime, datetime], ...]
    quality_gate: ThresholdQualityGate
    minimum_tail_storms: int
    statistics: tuple[PdirStatistic, ...]

    @property
    def pins(self):
        return {BASIN: self.receipt["basin_snapshot"], CURVE_NUMBER: self.receipt["cn_snapshot"],
                WEATHER: self.receipt["weather_snapshot"]}

    @property
    def expected_hours(self):
        return sum((end - start) // HOUR for start, end in self.periods)

    def metadata(self, as_of):
        return {
            "reference_set_kind": LIVE_PDIR_KIND, "reference_version": self.reference["version"],
            "validation_status": "experimental", "validation": self.fit["validation"],
            "eligible_for_operational_publish": False, "run_mode": "operational",
            "scope_id": self.reference["scope_id"], "season_group": SEASONAL_GROUP, "timezone": "Asia/Ho_Chi_Minh",
            "reference_periods": [[start.isoformat(), end.isoformat()] for start, end in self.periods],
            "reference_start": self.periods[0][0].isoformat(), "reference_end": self.periods[-1][1].isoformat(),
            "reference_years": self.fit["fit_years"], "holdout_year": self.fit["holdout_year"],
            "as_of_time": as_of.isoformat(), "clock": self.receipt["clock"],
            "fit_weather_storage": "offline_pdir_archive",
            "rain_source_policy_id": LIVE_PDIR_SOURCE_POLICY,
            "source_profile": self.reference["profiles"]["rain_1h_mm"],
            "basin_version": self.reference["basin_version"], "cn_build_version": self.reference["cn_build_version"],
            "cn_snapshot": self.receipt["cn_snapshot"], "cn_mode": self.receipt["cn_mode"],
            "dry_gap_hours": self.receipt["dry_gap_hours"], "warmup_hours": self.receipt["warmup_hours"],
            "initial_abstraction_ratio": self.receipt["initial_abstraction_ratio"],
            "minimum_weather_coverage": self.reference["minimum_weather_coverage"],
            "minimum_cn_coverage": self.reference["minimum_cn_coverage"],
            "quality_gate": self.quality_gate.model_dump(), "minimum_tail_storms": self.minimum_tail_storms,
            "artifact_sha256": digest(self.hashes), "artifact_file_sha256": self.hashes,
            "pdir_signals_sha256": self.receipt["signal_sha256"],
        }

    def rows(self, reference_set_id, as_of):
        artifact_sha256 = digest(self.hashes)
        profile = canonical([self.reference["profiles"]["rain_1h_mm"]])
        for item in self.statistics:
            kind, window, quantile = _METRICS[item.signal]
            flags = item.quality_flags(
                self.expected_hours, self.fit["fit_years"], self.quality_gate, self.minimum_tail_storms,
            )
            yield {
                "reference_id": "ref-" + digest([reference_set_id, item.basin_id, kind, window, SEASONAL_GROUP, profile]),
                "reference_set_id": reference_set_id, "basin_id": item.basin_id,
                "basin_version": self.reference["basin_version"], "reference_kind": kind, "window_hours": window,
                "season": SEASONAL_GROUP, "run_mode": "operational", "rain_source_policy_id": LIVE_PDIR_SOURCE_POLICY,
                "reference_start": self.periods[0][0], "reference_end": self.periods[-1][1], "as_of_time": as_of,
                "weather_snapshot_id": self.receipt["weather_snapshot"],
                "minimum_weather_coverage": self.reference["minimum_weather_coverage"],
                "minimum_reference_coverage": self.quality_gate.minimum_coverage_fraction,
                "minimum_samples": self.quality_gate.minimum_samples, "sample_count": item.fit_sample_count,
                "expected_count": self.expected_hours, "coverage_fraction": item.fit_reference_coverage_fraction,
                "p99_mm": item.candidate_mm if quantile == 0.99 else None,
                "p95_mm": item.candidate_mm if quantile == 0.95 else None,
                "quality_status": "passed" if item.candidate_mm is not None else "warning",
                "pipeline_run_id": reference_set_id, "source_profile_json": profile,
                "reference_set_kind": LIVE_PDIR_KIND, "artifact_sha256": artifact_sha256,
                "cn_build_version": self.reference["cn_build_version"] if kind == SEASONAL_EXCESS_KIND else None,
                "independent_storm_count": item.fit_independent_storm_count, "tail_sample_count": item.fit_tail_sample_count,
                "tail_storm_count": item.fit_tail_storm_count, "stable_within_factor_two": item.stable_across_fit_seasons,
                "quality_flags_json": canonical(flags),
            }


def load_live_pdir_study(root: Path, directory: Path):
    config_bytes = (root / REFERENCE_PATH).read_bytes()
    reference = validate_reference(json.loads(config_bytes))
    fit_bytes = (directory / "experimental-reference.json").read_bytes()
    receipt_bytes = (directory / "pdir-signals.json").read_bytes()
    hashes = {
        "experimental-reference.json": sha256(fit_bytes).hexdigest(),
        "pdir-signals.json": sha256(receipt_bytes).hexdigest(),
        str(REFERENCE_PATH): sha256(config_bytes).hexdigest(),
    }
    fit, receipt = json.loads(fit_bytes), json.loads(receipt_bytes)
    if (hashes["experimental-reference.json"] != reference["reference_sha256"]
            or hashes["pdir-signals.json"] != fit["pdir_receipt_sha256"]
            or receipt["signal_sha256"] != fit["pdir_signals_sha256"]):
        raise ValueError("PDIR publication artifacts disagree with the approved Live reference checksums")
    if (fit["status"] != "experimental" or fit["validation"] != "coverage_and_workload_only"
            or fit["eligible_for_operational_publish"] is not False
            or fit["version"] != reference["version"] or fit["cn_mode"] != receipt["cn_mode"]
            or receipt["cn_mode"] != "fixed_cn_ii" or receipt["clock"] != "archive_valid_time_only"
            or tuple(reference["months"]) != SEASONAL_MONTHS or fit["months"] != reference["months"]
            or fit["maximum_fit_year_quantile_ratio"] != 2):
        raise ValueError("PDIR publication requires the frozen experimental Live 06–09 study")
    if (any(fit[key] != reference[key] or receipt[key] != reference[key]
            for key in ("basin_version", "cn_build_version", "dry_gap_hours"))
            or any(receipt[key] != reference[key]
                   for key in ("cn_snapshot", "warmup_hours", "initial_abstraction_ratio", "minimum_weather_coverage"))
            or receipt.get("minimum_cn_coverage", 0.95) != reference["minimum_cn_coverage"]
            or len(reference["thresholds"]) != receipt["basin_count"]
            or assessment_scope_id(reference["basin_version"], reference["thresholds"]) != reference["scope_id"]):
        raise ValueError("PDIR fit evidence differs from the approved Live scope or configuration")

    years = fit["fit_years"]
    cohort = [*years, fit["holdout_year"]]
    if (len(years) < 2 or cohort != sorted(set(cohort)) or receipt["years"] != cohort
            or receipt["periods"] != [[stamp.isoformat() for stamp in _study_period(year)] for year in cohort]):
        raise ValueError("PDIR study must use full local June–September seasons with a separate holdout")
    gate_config = dict(fit["fit_quality_gate"])
    minimum_tail = gate_config.pop("minimum_tail_storms")
    gate = ThresholdQualityGate.model_validate(gate_config)
    if type(minimum_tail) is not int or minimum_tail < 3:
        raise ValueError("PDIR study requires at least three independent tail storms")
    approved = {(basin, signal): signals[signal] for basin, signals in reference["thresholds"].items()
                for signal in _METRICS}
    observed = {}
    statistics = []
    for record in fit["basin_results"]:
        if record["signal"] not in _METRICS:
            continue
        item = PdirStatistic.model_validate(record)
        key = item.basin_id, item.signal
        _, width, quantile = _METRICS[item.signal]
        profile = [item.source_id, item.source_product, item.source_grid_version]
        if (key in observed or (item.window_hours, item.quantile) != (width, quantile)
                or profile != reference["profiles"][item.signal]):
            raise ValueError("invalid or duplicate PDIR basin, signal, window or source profile")
        observed[key] = item.candidate_mm
        statistics.append(item)
    if observed != approved or not any(value is not None for value in observed.values()):
        raise ValueError("PDIR frozen candidates differ from the Live reference values or basin coverage")
    return LivePdirStudy(reference, fit, receipt, hashes, tuple(_study_period(year) for year in years),
                         gate, minimum_tail, tuple(statistics))
