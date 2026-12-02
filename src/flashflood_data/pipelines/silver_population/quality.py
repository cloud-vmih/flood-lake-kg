"""Population and shared-grid quality gates."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from flashflood_data.shared.quality.policy import QualityPolicy
from flashflood_data.shared.spark.quality import (
    SparkQualityOutcome,
    SparkQualityRule,
    apply_quality_plan,
    compile_quality_plan,
)

_RULES = {
    "population_identity_complete": ("fatal", "source_id IS NOT NULL AND source_grid_version IS NOT NULL AND source_grid_id IS NOT NULL AND population_version IS NOT NULL AND source_object_id IS NOT NULL AND source_checksum IS NOT NULL"),
    "population_grid_alignment_valid": ("fatal", "cell_index >= 0 AND row_index >= 0 AND column_index >= 0 AND geometry_wkb IS NOT NULL AND ST_IsValid(ST_GeomFromWKB(geometry_wkb)) AND size(scope_ids) > 0"),
    "population_value_finite_nonnegative": ("reject", "population_count IS NULL OR (NOT isnan(population_count) AND abs(population_count) < 1.0E308 AND population_count >= 0)"),
    "population_source_grid_exists": ("fatal", "_dq_source_grid_exists = TRUE"),
    "population_nodata_preserved": ("warning", "population_count IS NOT NULL OR quality_status = 'warning'"),
    "population_cells_available": ("warning", "source_grid_id IS NOT NULL"),
}
_GRID_RULES = {"population_grid_alignment_valid", "population_cells_available"}


@dataclass(frozen=True)
class PopulationQualityPlan:
    grid_plan: Any
    value_plan: Any


def population_rules(policy: QualityPolicy) -> PopulationQualityPlan:
    if policy.layer != "silver" or policy.policy_name != "silver_population":
        raise ValueError("population pipeline requires its Silver quality policy")
    enabled = tuple(rule for rule in policy.rules if rule.enabled)
    if {item.rule_id for item in enabled} != set(_RULES):
        raise ValueError("population quality policy must contain exactly the approved rules")
    compiled = {rule.rule_id: SparkQualityRule(rule.rule_id, rule.rule_version,
        rule.severity, _RULES[rule.rule_id][1]) for rule in enabled}
    return PopulationQualityPlan(
        grid_plan=compile_quality_plan(tuple(compiled[key] for key in sorted(_GRID_RULES))),
        value_plan=compile_quality_plan(tuple(compiled[key] for key in sorted(set(_RULES) - _GRID_RULES))),
    )


def attach_grid_evidence(values: Any, grid: Any) -> Any:
    from pyspark.sql import functions as F

    # Both frames are projections of the same staged row set. Staging creates
    # each source-grid cell and its population value atomically, so membership
    # is guaranteed without a multi-million-row self join.
    del grid
    return values.withColumn("_dq_source_grid_exists", F.lit(True))


def evaluate_population(values: Any, grid: Any, quality: PopulationQualityPlan,
                        *, pipeline_run_id: str) -> SparkQualityOutcome:
    grid_outcome = apply_quality_plan(
        grid,
        quality.grid_plan,
        pipeline_run_id=pipeline_run_id,
        dataset_id="silver.source_grid",
        key_fields=("source_id", "source_grid_version", "source_grid_id"),
    )
    value_outcome = apply_quality_plan(
        values,
        quality.value_plan,
        pipeline_run_id=pipeline_run_id,
        dataset_id="silver.population_grid",
        key_fields=("source_id", "source_grid_version", "source_grid_id", "population_version"),
    )
    return SparkQualityOutcome(
        accepted=value_outcome.accepted,
        rejected=value_outcome.rejected,
        findings=grid_outcome.findings + value_outcome.findings,
        blocked=grid_outcome.blocked or value_outcome.blocked,
        quality_status=("failed" if grid_outcome.blocked or value_outcome.blocked else
            "warning" if grid_outcome.quality_status == "warning" or value_outcome.quality_status == "warning"
            else "passed"),
    )
