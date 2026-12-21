"""Domain quality gates for normalized facilities and their basin relations."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from flashflood_data.shared.quality.policy import QualityPolicy, QualityRule
from flashflood_data.shared.spark.quality import (
    SparkQualityOutcome,
    SparkQualityPlan,
    SparkQualityRule,
    apply_quality_plan,
    compile_quality_plan,
)

FACILITY_COLUMNS = (
    "facility_id", "facility_version", "facility_type", "name", "geometry_wkb",
    "crs", "capacity", "criticality_level", "source_object_id", "valid_from",
    "valid_to", "is_current",
)
FACILITY_BASIN_COLUMNS = (
    "facility_id", "facility_version", "basin_id", "basin_version",
    "geometry_processing_version", "spatial_relation", "distance_to_stream_m",
    "distance_to_outlet_m", "quality_status",
)

_FACILITY_RULES = {
    "facility_business_key_unique",
    "facility_geometry_valid",
    "facility_source_object_present",
    "facility_mapping_allowed",
    "facility_capacity_available",
    "facility_capacity_nonnegative",
    "facility_possible_duplicate",
}
_RELATION_RULES = {
    "facility_basin_business_key_unique",
    "facility_basin_foreign_keys_exist",
    "facility_basin_geometry_valid",
    "facility_basin_distance_available",
}


@dataclass(frozen=True)
class FacilitiesQualityPlans:
    facilities: SparkQualityPlan
    relations: SparkQualityPlan


def _sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _rule_predicate(rule: QualityRule, allowed_types: tuple[str, ...]) -> str:
    if rule.rule_id == "facility_business_key_unique":
        return "_dq_business_key_count = 1"
    if rule.rule_id == "facility_geometry_valid":
        return (
            "geometry_wkb IS NOT NULL AND crs = 'EPSG:4326' AND "
            "ST_IsValid(ST_GeomFromWKB(geometry_wkb)) AND "
            "NOT ST_IsEmpty(ST_GeomFromWKB(geometry_wkb))"
        )
    if rule.rule_id == "facility_source_object_present":
        return "source_object_id IS NOT NULL AND trim(source_object_id) <> ''"
    if rule.rule_id == "facility_mapping_allowed":
        choices = ", ".join(_sql_literal(value) for value in allowed_types)
        return f"facility_type IN ({choices})"
    if rule.rule_id == "facility_capacity_available":
        return "capacity IS NOT NULL"
    if rule.rule_id == "facility_capacity_nonnegative":
        return "capacity IS NULL OR capacity >= 0"
    if rule.rule_id == "facility_possible_duplicate":
        return "_dq_duplicate_candidate = FALSE"
    if rule.rule_id == "facility_basin_business_key_unique":
        return "_dq_business_key_count = 1"
    if rule.rule_id == "facility_basin_foreign_keys_exist":
        return "_dq_facility_fk_exists = TRUE AND _dq_basin_fk_exists = TRUE"
    if rule.rule_id == "facility_basin_geometry_valid":
        return "_dq_facility_geometry_valid = TRUE AND _dq_basin_geometry_valid = TRUE"
    if rule.rule_id == "facility_basin_distance_available":
        return "distance_to_stream_m IS NOT NULL OR distance_to_outlet_m IS NOT NULL"
    raise ValueError(f"unsupported facilities quality rule: {rule.rule_id}")


def compile_facilities_quality_plans(
    policy: QualityPolicy,
    allowed_types: tuple[str, ...],
) -> FacilitiesQualityPlans:
    """Compile the complete, versioned facilities policy; reject missing rules."""
    if policy.layer != "silver" or policy.policy_name != "silver_facilities":
        raise ValueError("facilities pipeline requires its Silver quality policy")
    enabled = tuple(rule for rule in policy.rules if rule.enabled)
    rule_ids = {rule.rule_id for rule in enabled}
    if rule_ids != _FACILITY_RULES | _RELATION_RULES or len(enabled) != len(rule_ids):
        raise ValueError("facilities quality policy must contain exactly the approved domain rules")
    compiled = {
        rule.rule_id: SparkQualityRule(
            rule_id=rule.rule_id,
            rule_version=rule.rule_version,
            severity=rule.severity,
            predicate_sql=_rule_predicate(rule, allowed_types),
        )
        for rule in enabled
    }
    return FacilitiesQualityPlans(
        facilities=compile_quality_plan(
            tuple(compiled[rule_id] for rule_id in sorted(_FACILITY_RULES))
        ),
        relations=compile_quality_plan(
            tuple(compiled[rule_id] for rule_id in sorted(_RELATION_RULES))
        ),
    )


def _with_unique_count(frame: Any, keys: tuple[str, ...]) -> Any:
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    return frame.withColumn(
        "_dq_business_key_count",
        F.count(F.lit(1)).over(Window.partitionBy(*keys)),
    )


def evaluate_facilities(
    frame: Any,
    plan: SparkQualityPlan,
    *,
    pipeline_run_id: str,
) -> SparkQualityOutcome:
    return apply_quality_plan(
        _with_unique_count(frame, ("facility_id", "facility_version")),
        plan,
        pipeline_run_id=pipeline_run_id,
        dataset_id="silver.dim_facility",
        key_fields=("facility_id", "facility_version"),
    )


def prepare_facility_basin_quality_frame(
    relations: Any,
    facilities: Any,
    basins: Any,
) -> Any:
    """Attach FK and geometry evidence to relation rows without changing output fields."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    facility_evidence = facilities.select(
        "facility_id",
        "facility_version",
        F.lit(True).alias("_dq_facility_fk_exists"),
        F.expr(
            "geometry_wkb IS NOT NULL AND crs = 'EPSG:4326' AND "
            "ST_IsValid(ST_GeomFromWKB(geometry_wkb)) AND "
            "NOT ST_IsEmpty(ST_GeomFromWKB(geometry_wkb))"
        ).alias("_dq_facility_geometry_valid"),
    )
    basin_evidence = basins.select(
        "basin_id",
        "basin_version",
        F.lit(True).alias("_dq_basin_fk_exists"),
        F.expr(
            "geometry_wkb IS NOT NULL AND crs = 'EPSG:4326' AND "
            "ST_IsValid(ST_GeomFromWKB(geometry_wkb)) AND "
            "NOT ST_IsEmpty(ST_GeomFromWKB(geometry_wkb))"
        ).alias("_dq_basin_geometry_valid"),
    )
    checked = (
        relations.alias("r")
        .join(
            facility_evidence.alias("f"),
            (F.col("r.facility_id") == F.col("f.facility_id"))
            & (F.col("r.facility_version") == F.col("f.facility_version")),
            "left",
        )
        .join(
            basin_evidence.alias("b"),
            (F.col("r.basin_id") == F.col("b.basin_id"))
            & (F.col("r.basin_version") == F.col("b.basin_version")),
            "left",
        )
        .select(
            "r.*",
            F.coalesce(F.col("f._dq_facility_fk_exists"), F.lit(False)).alias("_dq_facility_fk_exists"),
            F.coalesce(F.col("b._dq_basin_fk_exists"), F.lit(False)).alias("_dq_basin_fk_exists"),
            F.coalesce(F.col("f._dq_facility_geometry_valid"), F.lit(False)).alias("_dq_facility_geometry_valid"),
            F.coalesce(F.col("b._dq_basin_geometry_valid"), F.lit(False)).alias("_dq_basin_geometry_valid"),
        )
    )
    keys = (
        "facility_id", "facility_version", "basin_id", "basin_version",
        "geometry_processing_version",
    )
    return checked.withColumn(
        "_dq_business_key_count",
        F.count(F.lit(1)).over(Window.partitionBy(*keys)),
    )


def evaluate_facility_basin(
    frame: Any,
    plan: SparkQualityPlan,
    *,
    pipeline_run_id: str,
) -> SparkQualityOutcome:
    return apply_quality_plan(
        frame,
        plan,
        pipeline_run_id=pipeline_run_id,
        dataset_id="silver.facility_basin",
        key_fields=(
            "facility_id", "facility_version", "basin_id", "basin_version",
            "geometry_processing_version",
        ),
    )


def facility_publish_frame(frame: Any) -> Any:
    return frame.select(*FACILITY_COLUMNS)


def facility_basin_publish_frame(frame: Any, *, overall_status: str = "passed") -> Any:
    from pyspark.sql import functions as F

    if overall_status not in {"passed", "warning"}:
        raise ValueError("published facility-basin rows require passed or warning status")
    return frame.withColumn(
        "quality_status",
        F.when(
            (F.col("quality_status") == "warning") | (F.lit(overall_status) == "warning"),
            F.lit("warning"),
        ).otherwise(F.lit("passed")),
    ).select(*FACILITY_BASIN_COLUMNS)
