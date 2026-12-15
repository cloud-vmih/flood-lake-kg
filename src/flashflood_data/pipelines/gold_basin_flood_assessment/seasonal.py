"""Look up explicitly selected Gold thresholds on the exact replay grain."""

import json
from dataclasses import asdict, dataclass
from datetime import datetime
from math import isfinite

from flashflood_data.pipelines.gold_basin_flood_assessment.models import HOUR
from flashflood_data.pipelines.gold_basin_flood_assessment.policy_a import (
    ThresholdQualityGate,
    _profile,
)
from flashflood_data.pipelines.gold_scs_cn_reference.models import (
    RAIN_KIND,
    RAIN_WINDOWS,
    SEASONAL_EXCESS_KIND,
    SEASONAL_GROUP,
    SEASONAL_KIND,
    SEASONAL_MONTHS,
    SEASONAL_RUNOFF_KIND,
    VIETNAM,
)

_POLICY_KINDS = {"excess_rainfall_mm": SEASONAL_EXCESS_KIND, "runoff_mm": SEASONAL_RUNOFF_KIND}
_VALID_METRICS = {(RAIN_KIND, window) for window in RAIN_WINDOWS} | {(kind, 3) for kind in _POLICY_KINDS.values()}


@dataclass(frozen=True)
class SeasonalThreshold:
    reference_id: str
    reference_set_id: str
    season: str
    window_hours: int
    quantile: float
    value_mm: float | None
    quality_status: str
    sample_count: int
    independent_storm_count: int
    tail_sample_count: int
    tail_storm_count: int
    reference_coverage_fraction: float
    stable_within_factor_two: bool

    def evidence(self):
        return asdict(self)


class SeasonalReferences:
    def __init__(self, plan, rows):
        metadata = plan["seasonal_reference"]
        self.version = plan["reference_set_id"]
        self.validation_status = metadata["validation_status"]
        self.cohort_id = "era5-land-06-09"
        self.calibration_run_id = metadata["selection_digest"]
        self.reference_start = datetime.fromisoformat(metadata["reference_start"])
        self.reference_end = datetime.fromisoformat(plan["reference_end"])
        self.selection_end = datetime.fromisoformat(metadata["selection_end"])
        self.published_at = datetime.fromisoformat(plan["reference_published_at"])
        if not self.reference_start < self.reference_end < self.selection_end <= self.published_at:
            raise ValueError("invalid seasonal fit, model-selection and publication periods")
        self.quality_gate = ThresholdQualityGate.model_validate(metadata["quality_gate"])
        self.minimum_tail_storms = metadata["minimum_tail_storms"]
        self.index = {}
        for row in rows:
            kind, window = row["reference_kind"], row["window_hours"]
            profile = tuple(tuple(source) for source in json.loads(row["source_profile_json"]))
            key = row["basin_id"], kind, window, row["season"], profile
            if (
                key in self.index or (kind, window) not in _VALID_METRICS
                or row["reference_set_id"] != self.version or row["season"] != SEASONAL_GROUP
                or row["reference_set_kind"] != SEASONAL_KIND or row["run_mode"] != "retrospective"
                or row["basin_version"] != plan["basin_version"] or row["artifact_sha256"] != metadata["artifact_sha256"]
                or row["selection_end"] != self.selection_end
                or (kind == SEASONAL_EXCESS_KIND and row["cn_build_version"] != plan["cn_build_version"])
            ):
                raise ValueError("incompatible or duplicate row in the pinned seasonal reference set")
            rain = kind == RAIN_KIND
            value = row["p99_mm"] if rain else row["p95_mm"]
            status = row["quality_status"]
            ref = SeasonalThreshold(
                row["reference_id"], self.version, row["season"], window, 0.99 if rain else 0.95,
                value, status, row["sample_count"], row["independent_storm_count"], row["tail_sample_count"],
                row["tail_storm_count"], row["coverage_fraction"], row["stable_within_factor_two"],
            )
            if not (
                (status == "passed" and value is not None and isfinite(value) and value > 0
                 and self.quality_gate.accepts(ref) and ref.tail_storm_count >= self.minimum_tail_storms)
                or (status == "warning" and value is None)
            ):
                raise ValueError("pinned seasonal percentile conflicts with its quality status")
            self.index[key] = ref

    def eligible(self, as_of_time, weather_start, run_mode):
        return (
            run_mode == "retrospective" and self.published_at <= as_of_time
            and self.selection_end <= weather_start
        )

    def match(self, basin, kind, window, target, profile):
        if target.astimezone(VIETNAM).month in SEASONAL_MONTHS:
            return self.index.get((basin, kind, window, SEASONAL_GROUP, profile))
        return None

    def policy_threshold(self, basin, signal, target, profile):
        return self.match(basin, _POLICY_KINDS[signal], 3, target, profile)

    def apply_rain(self, row, request):
        target = datetime.fromisoformat(row["target_time"])
        window = row["window_hours"]
        value = row["rainfall_mm"]
        sources = row["source_refs"]
        profile = _profile(item.get("rainfall") for item in sources.get("hours", ()))
        threshold = self.match(row["basin_id"], RAIN_KIND, window, target, profile)
        if (
            value is None or threshold is None or threshold.quality_status != "passed"
            or not self.eligible(request.as_of_time, target - window * HOUR, request.run_mode)
        ):
            return {
                **row, "rain_reference_mm": None, "rain_reference_id": None, "rain_ratio": None,
                "quality_status": "warning",
                "reason_codes": sorted({*row["reason_codes"], "RAINFALL_REFERENCE_UNAVAILABLE"}),
            }
        ratio = value / threshold.value_mm
        if not isfinite(ratio):
            raise ValueError("seasonal rainfall ratio is outside the finite numerical domain")
        return {
            **row, "rain_reference_mm": threshold.value_mm, "rain_reference_id": threshold.reference_id,
            "rain_ratio": ratio, "source_refs": {**sources, "rain_reference": {
                **threshold.evidence(), "p99_mm": threshold.value_mm, "source_profile": profile,
                "reference_end": self.reference_end.isoformat(), "reference_published_at": self.published_at.isoformat(),
                "selection_end": self.selection_end.isoformat(),
            }},
        }
