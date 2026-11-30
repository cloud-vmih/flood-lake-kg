"""Check the versioned graph and basin coverage before publishing any table."""

from dataclasses import dataclass
from typing import Any

from flashflood_data.pipelines.silver_road.config import RoadNetworkConfig, RoadOutputTables
from flashflood_data.pipelines.silver_road.models import BASIN_KEYS, EDGE_KEYS, NODE_KEYS
from flashflood_data.pipelines.silver_road.normalize import NODE_REFS_RULE
from flashflood_data.shared.quality.models import QualityFinding
from flashflood_data.shared.quality.policy import QualityPolicy
from flashflood_data.shared.spark.quality import (
    SparkQualityRule,
    apply_quality_plan,
    compile_quality_plan,
)

_EPSILON = 1e-6
_NODE = {
    "road_node_key": ("fatal", "road_node_id <> '' AND _same_key = 1 AND _one_version"),
    "road_node_geometry": (
        "fatal",
        (
            "crs = 'EPSG:4326' AND geometry_wkb IS NOT NULL AND NOT ST_IsEmpty(ST_GeomFromWKB(geometry_wkb)) "
            "AND ST_IsValid(ST_GeomFromWKB(geometry_wkb)) AND ST_GeometryType(ST_GeomFromWKB(geometry_wkb)) IN ('ST_Point','Point') "
            "AND source_object_id <> '' AND node_type IN ('junction','endpoint','access_point')"
        ),
    ),
}
_EDGE = {
    "road_edge_key": ("fatal", "road_edge_id <> '' AND _same_key = 1 AND _one_version"),
    "road_edge_geometry": (
        "fatal",
        (
            "crs = 'EPSG:4326' AND geometry_wkb IS NOT NULL AND NOT ST_IsEmpty(ST_GeomFromWKB(geometry_wkb)) "
            "AND ST_IsValid(ST_GeomFromWKB(geometry_wkb)) AND ST_GeometryType(ST_GeomFromWKB(geometry_wkb)) IN ('ST_LineString','LineString') "
            "AND source_object_id <> '' AND oneway IS NOT NULL"
        ),
    ),
    "road_edge_metrics_valid": (
        "fatal",
        (
            "length_m > 0 AND NOT isnan(length_m) AND length_m < CAST('Infinity' AS DOUBLE) "
            "AND (base_travel_time_s IS NULL OR (base_travel_time_s > 0 AND "
            "NOT isnan(base_travel_time_s) AND base_travel_time_s < CAST('Infinity' AS DOUBLE)))"
        ),
    ),
    "road_edge_nodes_exist": ("fatal", "_has_from AND _has_to"),
    "road_edge_travel_time_available": ("warning", "base_travel_time_s IS NOT NULL"),
    "road_edge_grade_clear": ("warning", "_grade_ambiguous = FALSE"),
}
_BASIN = {
    "road_basin_key": (
        "fatal",
        (
            "road_edge_id <> '' AND basin_id <> '' AND basin_version <> '' "
            "AND geometry_processing_version <> '' AND _same_key = 1 AND _one_version"
        ),
    ),
    "road_basin_references_exist": ("fatal", "_edge_length IS NOT NULL AND _has_basin"),
    "road_basin_ratio_valid": (
        "fatal",
        (
            f"length_inside_m > 0 AND intersection_ratio > 0 AND intersection_ratio <= {1 + _EPSILON} "
            f"AND abs(length_inside_m / _edge_length - intersection_ratio) <= {_EPSILON} "
            "AND quality_status IN ('passed','warning')"
        ),
    ),
    "road_basin_total_ratio_consistent": ("warning", f"_total_edge_ratio <= {1 + _EPSILON}"),
    "road_basin_coverage": ("warning", "_total_edge_ratio >= 0.9"),
}
_SOURCE_RULES = (
    "road_osm_way_identity_valid",
    "road_osm_oneway_supported",
    "road_osm_geometry_valid",
    "road_osm_crs_supported",
)


@dataclass(frozen=True)
class RoadQualityOutcome:
    findings: dict[str, tuple[QualityFinding, ...]]
    blocked: bool


def _validate_policy(policy: QualityPolicy, *, require_osm_node_refs: bool = False) -> dict:
    rules = {rule.rule_id: rule for rule in policy.rules if rule.enabled}
    required = {
        **{name: severity for name, (severity, _) in (_NODE | _EDGE | _BASIN).items()},
        **dict.fromkeys(_SOURCE_RULES, "reject"),
        "road_basin_nonempty": "fatal",
    }
    if require_osm_node_refs or NODE_REFS_RULE in rules:
        required[NODE_REFS_RULE] = "reject"
    if (
        policy.policy_name != "silver_road_network"
        or policy.layer != "silver"
        or {name: rule.severity for name, rule in rules.items()} != required
    ):
        raise ValueError(
            "road quality policy must enable all road rules with their declared severity"
        )
    return rules


def _prepared(frame: Any, keys: tuple[str, ...], *, versions: tuple[str, ...]) -> Any:
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    # Only group by version when computing uniqueness. Distinct is limited to
    # the compact version tuple, never to the wide geometry columns.
    unique_version = (
        frame.select(*versions).distinct().agg((F.count(F.lit(1)) == 1).alias("_one_version"))
    )
    return frame.withColumn(
        "_same_key", F.count(F.lit(1)).over(Window.partitionBy(*keys))
    ).crossJoin(unique_version)


def evaluate_road_bundle(
    nodes: Any,
    edges: Any,
    relations: Any,
    policy: QualityPolicy,
    *,
    pipeline_run_id: str,
    basins: Any | None = None,
    config: RoadNetworkConfig | None = None,
) -> RoadQualityOutcome:
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    rules = _validate_policy(
        policy, require_osm_node_refs=config is not None and config.require_osm_node_refs
    )
    tables = config.output_tables if config is not None else RoadOutputTables()
    node_keys = nodes.select(*NODE_KEYS).distinct()
    prepared_edges = edges.join(
        node_keys.withColumnRenamed("road_node_id", "from_node_id").withColumn(
            "_has_from", F.lit(True)
        ),
        ["from_node_id", "road_version"],
        "left",
    ).join(
        node_keys.withColumnRenamed("road_node_id", "to_node_id").withColumn(
            "_has_to", F.lit(True)
        ),
        ["to_node_id", "road_version"],
        "left",
    )
    if "_grade_ambiguous" not in prepared_edges.columns:
        prepared_edges = prepared_edges.withColumn("_grade_ambiguous", F.lit(False))
    relation_data = relations.join(
        edges.select(*EDGE_KEYS, F.col("length_m").alias("_edge_length")).dropDuplicates(EDGE_KEYS),
        list(EDGE_KEYS),
        "left",
    )
    if basins is not None:
        basin_keys = ["basin_id", "basin_version"]
        relation_data = relation_data.join(
            basins.select(*basin_keys).distinct().withColumn("_has_basin", F.lit(True)),
            basin_keys,
            "left",
        )
    else:
        # The production overlay already joins against the pinned basin snapshot.
        relation_data = relation_data.withColumn("_has_basin", F.lit(True))
    relation_data = relation_data.withColumn(
        "_total_edge_ratio", F.sum("intersection_ratio").over(Window.partitionBy(*EDGE_KEYS))
    )

    findings: dict[str, tuple[QualityFinding, ...]] = {}
    blocked = False
    for dataset, frame, checks, keys, versions in (
        (
            tables.node,
            nodes,
            _NODE,
            NODE_KEYS,
            ("road_version", "source_object_id"),
        ),
        (
            tables.edge,
            prepared_edges,
            _EDGE,
            EDGE_KEYS,
            ("road_version", "source_object_id"),
        ),
        (
            tables.basin,
            relation_data,
            _BASIN,
            BASIN_KEYS,
            ("road_version", "basin_version", "geometry_processing_version"),
        ),
    ):
        plan = compile_quality_plan(
            tuple(
                SparkQualityRule(name, rules[name].rule_version, rules[name].severity, predicate)
                for name, (_, predicate) in checks.items()
            )
        )
        outcome = apply_quality_plan(
            _prepared(frame, keys, versions=versions),
            plan,
            pipeline_run_id=pipeline_run_id,
            dataset_id=dataset,
            key_fields=keys,
        )
        findings[dataset] = outcome.findings
        blocked = blocked or outcome.blocked

    nonempty = bool(relations.take(1))
    findings[tables.basin] += (
        QualityFinding(
            rule_id="road_basin_nonempty",
            rule_version=rules["road_basin_nonempty"].rule_version,
            severity="fatal",
            status="passed" if nonempty else "failed",
            scope_key=tables.basin,
            observed_value={"has_local_overlap": nonempty},
            expected_value={"has_local_overlap": True},
        ),
    )
    return RoadQualityOutcome(findings=findings, blocked=blocked or not nonempty)
