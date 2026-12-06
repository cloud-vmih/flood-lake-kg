"""Deterministic Silver weather build decisions and versioned row selection."""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass
from typing import Any, Literal

from flashflood_data.shared.spark.models import PinnedSnapshot
from flashflood_data.shared.spark.snapshots import BuildRecord, plan_incremental_build

JOB_NAME = "silver_weather_aggregation"
REPAIR_JOB_NAME = "silver_weather_coverage_repair"
REPAIR_PREDECESSOR_POLICY = "complete-era5-predecessors-v1"
ALGORITHM_VERSION = "weather-normalize-aggregate-v4-coverage"
WEATHER_INPUTS = (
    "bronze.weather_raster_slice",
    "silver.source_grid",
    "silver.dim_basin",
    "meta.source_objects",
)
WEATHER_OUTPUTS = ("silver.grid_basin_weight", "silver.basin_weather_value")
WEIGHT_KEY = (
    "source_id",
    "source_grid_version",
    "source_grid_id",
    "basin_id",
    "basin_version",
    "geometry_processing_version",
)
WEATHER_KEY = ("business_key_hash",)


@dataclass(frozen=True)
class WeatherBuildPlan:
    action: Literal["build", "repair", "skip"]
    pipeline_run_id: str
    build_signature: str
    snapshots: tuple[PinnedSnapshot, ...]
    missing_outputs: tuple[str, ...]
    config_hash: str
    prior_run_id: str | None = None
    month_allowlist: tuple[str, ...] = ()
    repair_plan_checksum: str | None = None
    job_name: str = JOB_NAME

    def to_document(self) -> dict[str, object]:
        return asdict(self)

    @classmethod
    def from_document(cls, document: Mapping[str, Any]) -> WeatherBuildPlan:
        values = dict(document)
        values["snapshots"] = tuple(PinnedSnapshot(**row) for row in values["snapshots"])
        values["missing_outputs"] = tuple(values["missing_outputs"])
        values["month_allowlist"] = tuple(values.get("month_allowlist", ()))
        plan = cls(**values)
        if {s.table for s in plan.snapshots} != set(WEATHER_INPUTS) or len(plan.snapshots) != 4:
            raise ValueError("weather build requires exactly four pinned input tables")
        if plan.job_name not in {JOB_NAME, REPAIR_JOB_NAME}:
            raise ValueError("unknown weather job")
        if (plan.job_name == REPAIR_JOB_NAME) != bool(plan.month_allowlist):
            raise ValueError("repair job requires bounded months")
        if not set(plan.missing_outputs) <= set(WEATHER_OUTPUTS):
            raise ValueError("weather plan contains an unknown output table")
        return plan


def plan_weather_build(
    snapshots: Sequence[PinnedSnapshot],
    *,
    config_hash: str,
    history: Sequence[BuildRecord],
    month_allowlist: Sequence[str] = (),
    repair_plan_checksum: str | None = None,
    predecessor_dirty_months: Sequence[str] = (),
) -> WeatherBuildPlan:
    if {item.table for item in snapshots} != set(WEATHER_INPUTS) or len(snapshots) != 4:
        raise ValueError("weather build requires exactly four pinned input tables")
    months = set(month_allowlist)
    if any(re.fullmatch(r"[0-9]{4}-(0[1-9]|1[0-2])", m) is None for m in months):
        raise ValueError("invalid repair month allowlist")
    if len(months) > 12:
        raise ValueError("coverage repair allows at most 12 months")
    if bool(months) != bool(repair_plan_checksum):
        raise ValueError("coverage repair requires months and repair plan checksum")
    if repair_plan_checksum and re.fullmatch(r"[a-f0-9]{64}", repair_plan_checksum) is None:
        raise ValueError("invalid repair plan checksum")
    if not set(predecessor_dirty_months) <= months:
        raise ValueError("dirty predecessor months must belong to repair scope")
    for dirty in predecessor_dirty_months:
        year, month = map(int, dirty.split("-"))
        months.add(f"{year + (month == 12):04d}-{month % 12 + 1:02d}")
    if len(months) > 12:
        raise ValueError("coverage repair including predecessor dependencies allows at most 12 months")
    bounded_months = tuple(sorted(months))
    job_name = REPAIR_JOB_NAME if months else JOB_NAME
    signature_config = config_hash
    if months:
        signature_config = hashlib.sha256(
            json.dumps(
                {
                    "config_hash": config_hash,
                    "months": bounded_months,
                    "repair_plan_checksum": repair_plan_checksum,
                    "job_name": job_name,
                    "predecessor_policy": REPAIR_PREDECESSOR_POLICY,
                },
                sort_keys=True,
            ).encode()
        ).hexdigest()
    incremental = plan_incremental_build(
        snapshots=snapshots,
        config_hash=signature_config,
        policy_id="silver-weather-v1",
        algorithm_version=ALGORITHM_VERSION,
        contract_version="1.0",
        required_outputs=WEATHER_OUTPUTS,
        history=tuple(
            record for record in history if record.status in {"succeeded", "succeeded_with_warning"}
        ),
    )
    return WeatherBuildPlan(
        action=incremental.action,
        pipeline_run_id=f"silver-weather-{incremental.build_signature[:24]}",
        build_signature=incremental.build_signature,
        snapshots=tuple(sorted(snapshots)),
        missing_outputs=incremental.missing_outputs,
        config_hash=config_hash,
        prior_run_id=incremental.prior_run_id,
        month_allowlist=bounded_months,
        repair_plan_checksum=repair_plan_checksum,
        job_name=job_name,
    )


def missing_weight_rows(candidate: Any, existing: Any | None) -> Any:
    """Keep only exact grid/basin/algorithm combinations not already stored."""
    if existing is None:
        return candidate
    return candidate.join(
        existing.select(*WEIGHT_KEY).distinct(), on=list(WEIGHT_KEY), how="left_anti"
    )
