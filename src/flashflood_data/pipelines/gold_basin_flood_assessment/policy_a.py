"""Apply an explicitly selected threshold set to CURRENT 3h assessment signals."""

from datetime import datetime
from functools import cached_property
from hashlib import sha256
from math import isfinite
from pathlib import Path
from typing import Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, model_validator

from flashflood_data.pipelines.gold_basin_flood_assessment.models import HOUR, digest

POLICY_ID = "scs-cn-policy-a-v1"
_SIGNALS = ("excess_rainfall_mm", "runoff_mm")
_LEVELS = ("NOT_FLAGGED", "MONITOR", "PRIORITY_REVIEW")
_SOURCE_FIELDS = ("source_id", "source_product", "source_grid_version")


class SignalThreshold(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    basin_id: str = Field(min_length=1)
    basin_version: str = Field(min_length=1)
    configuration_id: str = Field(min_length=1)
    run_mode: Literal["operational", "retrospective"]
    signal: Literal["excess_rainfall_mm", "runoff_mm"]
    cn_build_version: str | None = Field(default=None, min_length=1)
    moisture_reference_set_id: str | None = Field(default=None, min_length=1)
    source_profile: tuple[tuple[str, str, str], ...] = Field(min_length=1)
    quantile: Literal[0.90, 0.95, 0.975, 0.99]
    value_mm: float = Field(gt=0, allow_inf_nan=False)
    sample_count: int = Field(ge=2, strict=True)
    independent_storm_count: int = Field(ge=1, strict=True)
    tail_sample_count: int = Field(ge=1, strict=True)
    reference_coverage_fraction: float = Field(ge=0, le=1, allow_inf_nan=False)

    @property
    def key(self):
        return (self.basin_id, self.basin_version, self.configuration_id, self.run_mode,
                self.signal, tuple(sorted(self.source_profile)),
                self.cn_build_version, self.moisture_reference_set_id)

    @model_validator(mode="after")
    def check_evidence(self):
        if len(set(self.source_profile)) != len(self.source_profile) or any(
            not part.strip() for source in self.source_profile for part in source
        ):
            raise ValueError("invalid Policy A source profile")
        if max(self.independent_storm_count, self.tail_sample_count) > self.sample_count:
            raise ValueError("Policy A reference counts exceed sample count")
        if self.signal == "excess_rainfall_mm" and not self.cn_build_version:
            raise ValueError("Excess thresholds require a Curve Number build")
        if self.signal == "runoff_mm" and (self.cn_build_version or self.moisture_reference_set_id):
            raise ValueError("Runoff thresholds cannot be scoped to a Curve Number input")
        return self


class ThresholdQualityGate(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    minimum_samples: int = Field(ge=2, strict=True)
    minimum_independent_storms: int = Field(ge=1, strict=True)
    minimum_tail_samples: int = Field(ge=1, strict=True)
    minimum_coverage_fraction: float = Field(gt=0, le=1, allow_inf_nan=False)

    def accepts(self, row):
        return (
            row.sample_count >= self.minimum_samples
            and row.independent_storm_count >= self.minimum_independent_storms
            and row.tail_sample_count >= self.minimum_tail_samples
            and row.reference_coverage_fraction >= self.minimum_coverage_fraction
        )


class PolicyThresholdSet(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    version: str = Field(min_length=1)
    validation_status: Literal["experimental", "validated"]
    cohort_id: str = Field(min_length=1)
    calibration_run_id: str = Field(min_length=1)
    reference_start: AwareDatetime
    reference_end: AwareDatetime
    published_at: AwareDatetime
    unit: Literal["mm"]
    quality_gate: ThresholdQualityGate
    thresholds: tuple[SignalThreshold, ...] = Field(min_length=1)

    @cached_property
    def index(self):
        return {row.key: row for row in self.thresholds}

    def eligible(self, as_of_time, weather_start, run_mode):
        return (
            self.published_at <= as_of_time and self.reference_end <= weather_start
            and (run_mode != "operational" or self.validation_status == "validated")
        )

    @model_validator(mode="after")
    def check_set(self):
        if not self.reference_start < self.reference_end <= self.published_at:
            raise ValueError("invalid Policy A reference and publication period")
        if len(self.index) != len(self.thresholds):
            raise ValueError("duplicate Policy A threshold for a basin, source profile and signal")
        return self


def load_threshold_set(path: Path):
    payload = path.read_bytes()
    return PolicyThresholdSet.model_validate_json(payload), sha256(payload).hexdigest()


def threshold_reference_id(version: str, threshold: SignalThreshold) -> str:
    """Identify a row of a frozen threshold set for publication and lookup."""
    return "policy-a-ref-" + digest([version, threshold.key])


def _profile(refs):
    profile = set()
    for ref in refs:
        if ref is None:
            continue
        source = tuple(ref.get(field) for field in _SOURCE_FIELDS)
        if not all(isinstance(part, str) and part for part in source):
            return ()
        profile.add(source)
    return tuple(sorted(profile))


def apply_policy_a(row, plan, request, thresholds, *, seasonal=False):
    """Preserve numerical scores and express classification coverage separately in evidence."""
    refs = row["source_refs"]
    target = datetime.fromisoformat(row["target_time"])
    window_start = target - 3 * HOUR
    available = thresholds.eligible(request.as_of_time, window_start, request.run_mode)
    window_cutoff = thresholds.selection_end if seasonal else thresholds.reference_end
    context = (row["basin_id"], row["basin_version"], plan["configuration_id"], request.run_mode)
    rain_refs = [item.get("rainfall") for item in refs.get("hours", ())]
    warmup = refs.get("storm_warmup", ())
    excess_start = min(
        (datetime.fromisoformat(ref["window_start"]) for ref in warmup if ref.get("window_start")),
        default=window_start,
    )
    profiles = (
        _profile([*warmup, *rain_refs]),
        _profile(item.get("runoff") for item in refs.get("hours", ())),
    )
    out = {}
    evidence = {}
    ratios = []
    exceedances = 0
    reasons = set(row["reason_codes"])
    for signal, short, profile, start in zip(
        _SIGNALS, ("excess", "runoff"), profiles, (excess_start, window_start), strict=True,
    ):
        signal_context = (
            (plan["cn_build_version"], plan.get("reference_set_id"))
            if signal == "excess_rainfall_mm" else (None, None)
        )
        key = (*context, signal, profile, *signal_context)
        threshold = None
        if available:
            threshold = (thresholds.policy_threshold(row["basin_id"], signal, target, profile)
                         if seasonal else thresholds.index.get(key))
        if threshold is not None and window_cutoff > start:
            reasons.add(f"{signal.upper()}_REFERENCE_OVERLAPS_INPUT")
            threshold = None
        if threshold is not None and (
            threshold.quality_status != "passed" if seasonal else not thresholds.quality_gate.accepts(threshold)
        ):
            reasons.add(f"{signal.upper()}_INSUFFICIENT_REFERENCE")
            threshold = None
        value = row[signal]
        ratio = value / threshold.value_mm if threshold is not None and value is not None else None
        if ratio is not None and not isfinite(ratio):
            raise ValueError("Policy A ratio is outside the finite numerical domain")
        reference_id = None
        if ratio is not None:
            reference_id = threshold.reference_id if seasonal else threshold_reference_id(thresholds.version, threshold)
        out[f"{short}_threshold_ref_id"] = reference_id
        out[f"{short}_ratio"] = ratio
        evidence[signal] = {
            "source_profile": profile, "threshold_reference_id": reference_id,
            "threshold": (threshold.evidence() if seasonal else threshold.model_dump(mode="json"))
                         if threshold is not None else None,
        }
        if ratio is not None:
            ratios.append(ratio)
            exceedances += value >= threshold.value_mm
        elif value is not None:
            reasons.add(f"{signal.upper()}_THRESHOLD_UNAVAILABLE")
    reasons.discard("THRESHOLD_UNCALIBRATED")
    if not available:
        reasons.add("THRESHOLD_SET_INELIGIBLE")
    if len(ratios) != len(_SIGNALS):
        reasons.add("POLICY_A_INPUT_INCOMPLETE")
    status = ("NO_DATA", "PARTIAL", "OK")[len(ratios)]
    return {
        **row,
        **out,
        "source_refs": {**refs, "classification": {
            "policy_id": POLICY_ID,
            "cohort_id": thresholds.cohort_id,
            "calibration_run_id": thresholds.calibration_run_id,
            "reference_start": thresholds.reference_start.isoformat(),
            "reference_end": thresholds.reference_end.isoformat(),
            **({"selection_end": thresholds.selection_end.isoformat()} if seasonal else {}),
            "threshold_published_at": thresholds.published_at.isoformat(),
            "quality_gate": thresholds.quality_gate.model_dump(),
            "input_data_status": row["data_status"],
            "signals": evidence,
        }},
        "threshold_version": thresholds.version,
        "calibration_status": thresholds.validation_status if ratios else "uncalibrated",
        "priority_level": _LEVELS[exceedances] if ratios else None,
        "ranking_ratio": max(ratios, default=None),
        "data_status": status,
        "quality_status": "warning" if status != "OK" else row["quality_status"],
        "reason_codes": sorted(reasons),
    }
