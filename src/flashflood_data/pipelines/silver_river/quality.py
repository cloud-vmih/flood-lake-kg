"""River rules compiled into the shared Spark DQ/quarantine framework."""

from __future__ import annotations

from dataclasses import dataclass, replace
from typing import Any

from flashflood_data.pipelines.silver_river.models import RiverTopologyReport
from flashflood_data.shared.quality.models import QualityFinding
from flashflood_data.shared.spark.quality import (
    SparkQualityOutcome,
    SparkQualityPlan,
    SparkQualityRule,
    apply_quality_plan,
    compile_quality_plan,
)

REACH_COLUMNS = (
    "river_reach_id",
    "river_version",
    "geometry_wkb",
    "crs",
    "hydrorivers_id",
    "osm_way_id",
    "river_name",
    "stream_order",
    "length_km",
    "upstream_node_id",
    "downstream_node_id",
    "source_object_id",
)
EDGE_COLUMNS = (
    "river_version",
    "upstream_reach_id",
    "downstream_reach_id",
    "topology_version",
    "length_km",
    "elevation_drop_m",
    "channel_slope_m_m",
    "quality_status",
    "dem_path_length_m",
    "hydraulic_method",
    "hydraulic_quality_status",
    "hydraulic_reason_code",
    "hydrology_artifact_id",
)
BASIN_COLUMNS = (
    "river_reach_id",
    "river_version",
    "basin_id",
    "basin_version",
    "geometry_processing_version",
    "length_inside_km",
    "intersection_ratio",
    "spatial_relation",
    "quality_status",
)
REACH_KEYS = ("river_reach_id", "river_version")
EDGE_KEYS = ("river_version", "upstream_reach_id", "topology_version")
BASIN_KEYS = (
    "river_reach_id",
    "river_version",
    "basin_id",
    "basin_version",
    "geometry_processing_version",
)
_RULES = {
    "river_business_key_unique": ("reach", "fatal"),
    "river_geometry_valid": ("reach", "fatal"),
    "river_length_positive": ("reach", "fatal"),
    "river_source_id_present": ("reach", "reject"),
    "river_geometry_usable": ("reach", "reject"),
    "river_topology_acyclic": ("edge", "fatal"),
    "river_internal_target_exists": ("edge", "fatal"),
    "river_edge_key_unique": ("edge", "fatal"),
    "river_dem_metrics_consistent": ("edge", "fatal"),
    "river_dem_samples_available": ("edge", "warning"),
    "river_endpoint_dangling": ("edge", "warning"),
    "river_basin_key_unique": ("basin", "fatal"),
    "river_basin_nonempty": ("basin", "fatal"),
    "river_basin_ratio_range": ("basin", "fatal"),
    "river_basin_zero_length_touch": ("basin", "warning"),
}


@dataclass(frozen=True)
class RiverQualityPlans:
    reach: SparkQualityPlan
    edge: SparkQualityPlan
    basin: SparkQualityPlan


def compile_river_quality_plans(
    policy: Any, report: RiverTopologyReport, *, check_dem: bool = True
) -> RiverQualityPlans:
    enabled = tuple(rule for rule in policy.rules if rule.enabled)
    if (
        policy.layer != "silver"
        or policy.policy_name != "silver_river_network"
        or {r.rule_id for r in enabled} != set(_RULES)
        or len(enabled) != len(_RULES)
    ):
        raise ValueError("river policy must contain exactly all approved River rules")
    if any(r.severity != _RULES[r.rule_id][1] for r in enabled):
        raise ValueError("river policy cannot downgrade approved rule severity")
    predicates = {
        "river_business_key_unique": "river_reach_id IS NULL OR _dq_key_count = 1",
        "river_geometry_valid": "NOT _geometry_usable OR ST_IsValid(ST_GeomFromWKB(geometry_wkb))",
        "river_length_positive": 'NOT _geometry_usable OR (length_km > 0 AND NOT isnan(length_km) AND length_km < CAST("Infinity" AS DOUBLE))',
        "river_source_id_present": "river_reach_id IS NOT NULL AND source_object_id IS NOT NULL AND trim(source_object_id) <> ''",
        "river_geometry_usable": "_geometry_usable = TRUE",
        "river_topology_acyclic": "FALSE" if report.cycle_reach_ids else "TRUE",
        "river_internal_target_exists": "FALSE"
        if report.rejected_target_ids
        else "downstream_reach_id IS NULL OR _target_exists",
        "river_edge_key_unique": "_dq_key_count = 1",
        "river_dem_samples_available": "_dem_status = 'sampled'",
        "river_dem_metrics_consistent": (
            "CASE WHEN _dem_status = 'sampled' THEN "
            "coalesce(hydraulic_method, 'endpoint_pixel') IN ('endpoint_pixel','dem_d8_topology_snap_v1') "
            "AND elevation_drop_m IS NOT NULL AND channel_slope_m_m IS NOT NULL "
            "AND elevation_drop_m >= 0 AND channel_slope_m_m >= 0 "
            "AND NOT isnan(elevation_drop_m) AND NOT isnan(channel_slope_m_m) "
            "AND elevation_drop_m < CAST('Infinity' AS DOUBLE) "
            "AND channel_slope_m_m < CAST('Infinity' AS DOUBLE) "
            "AND (CASE WHEN hydraulic_method = 'dem_d8_topology_snap_v1' "
            "THEN dem_path_length_m > 0 AND NOT isnan(dem_path_length_m) "
            "AND dem_path_length_m < CAST('Infinity' AS DOUBLE) "
            "AND hydrology_artifact_id IS NOT NULL "
            "AND hydraulic_quality_status IN ('passed','warning') ELSE length_km > 0 END) "
            "AND abs(channel_slope_m_m * (CASE WHEN hydraulic_method = 'dem_d8_topology_snap_v1' "
            "THEN dem_path_length_m ELSE length_km * 1000 END) - elevation_drop_m) <= 0.000001 "
            "ELSE elevation_drop_m IS NULL AND channel_slope_m_m IS NULL END"
        ),
        "river_endpoint_dangling": "_topology_quality_status <> 'warning'",
        "river_basin_key_unique": "_dq_key_count = 1",
        # Dataset-wide emptiness is evaluated explicitly by spark_job before
        # business publication; a per-row aggregate cannot fail on zero rows.
        "river_basin_nonempty": "TRUE",
        "river_basin_ratio_range": "(intersection_ratio >= 0 AND intersection_ratio <= 1 AND NOT isnan(intersection_ratio)) AND length_inside_km >= 0 AND NOT isnan(length_inside_km)",
        "river_basin_zero_length_touch": "spatial_relation <> 'touches' OR length_inside_km > 0",
    }
    grouped = {}
    for kind in ("reach", "edge", "basin"):
        grouped[kind] = compile_quality_plan(
            tuple(
                SparkQualityRule(r.rule_id, r.rule_version, r.severity, predicates[r.rule_id])
                for r in enabled
                if _RULES[r.rule_id][0] == kind
                and (check_dem or r.rule_id != "river_dem_samples_available")
            )
        )
    return RiverQualityPlans(**grouped)


def basin_nonempty_finding(row_count: int, *, rule_version: str = "v1") -> QualityFinding:
    return QualityFinding(
        rule_id="river_basin_nonempty",
        rule_version=rule_version,
        severity="fatal",
        status="passed" if row_count > 0 else "failed",
        scope_key="silver.river_basin",
        observed_value={"local_overlay_count": row_count},
        expected_value={"minimum_local_overlay_count": 1},
        failed_row_count=0,
    )


def _evaluate(
    frame: Any, plan: SparkQualityPlan, *, pipeline_run_id: str, dataset: str, keys: tuple[str, ...]
) -> Any:
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    prepared = frame.withColumn("_dq_key_count", F.count(F.lit(1)).over(Window.partitionBy(*keys)))
    return apply_quality_plan(
        prepared, plan, pipeline_run_id=pipeline_run_id, dataset_id=dataset, key_fields=keys
    )


def evaluate_reach_quality(frame: Any, plan: SparkQualityPlan, *, pipeline_run_id: str) -> Any:
    # Source feature identity survives missing canonical ID and makes quarantine
    # deterministic even when several source rows are missing their provider ID.
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    prepared = frame.withColumn(
        "_dq_key_count", F.count(F.lit(1)).over(Window.partitionBy(*REACH_KEYS))
    )
    context = {
        "pipeline_run_id": pipeline_run_id,
        "dataset_id": "silver.dim_river_reach",
        "key_fields": ("source_object_id", "_source_feature_id", "river_version"),
    }
    partition = apply_quality_plan(
        prepared,
        compile_quality_plan(plan.reject_rules),
        **context,
    )
    gate = apply_quality_plan(
        partition.accepted,
        compile_quality_plan((*plan.fatal_rules, *plan.warning_rules, *plan.info_rules)),
        **context,
    )
    return combine_reach_quality(partition, gate)


def combine_reach_quality(
    partition: SparkQualityOutcome, gate: SparkQualityOutcome
) -> SparkQualityOutcome:
    """A fatal accepted-row gate must not erase independent rejection evidence."""
    return replace(
        gate,
        rejected=partition.rejected,
        findings=(*partition.findings, *gate.findings),
    )


def evaluate_edge_quality(frame: Any, plan: SparkQualityPlan, *, pipeline_run_id: str) -> Any:
    if "_dem_status" not in frame.columns:
        from pyspark.sql import functions as F

        frame = frame.withColumn("_dem_status", F.lit("not_sampled"))
    if "_topology_quality_status" not in frame.columns:
        from pyspark.sql import functions as F

        frame = frame.withColumn("_topology_quality_status", F.col("quality_status"))
    return _evaluate(
        frame,
        plan,
        pipeline_run_id=pipeline_run_id,
        dataset="silver.river_reach_edge",
        keys=EDGE_KEYS,
    )


def evaluate_relation_quality(frame: Any, plan: SparkQualityPlan, *, pipeline_run_id: str) -> Any:
    return _evaluate(
        frame, plan, pipeline_run_id=pipeline_run_id, dataset="silver.river_basin", keys=BASIN_KEYS
    )
