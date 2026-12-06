"""Validate staging against pinned source records and retain quarantine evidence."""

from __future__ import annotations

from dataclasses import replace
from functools import reduce
from typing import TYPE_CHECKING, Any

from flashflood_data.pipelines.silver_crossings.models import OUTPUT_COLUMNS
from flashflood_data.pipelines.silver_crossings.transform import (
    INPUT_KEYS,
    OSM_INPUT_KEYS,
    OSM_KEYS,
    PAIR_KEYS,
    ROAD_EVIDENCE,
    basin_area,
    canonical_coordinates,
    crossing_key,
    metric_projection,
    prepare_source,
    tag_classification,
    usable_wkb,
)
from flashflood_data.shared.quality.models import QualityFinding
from flashflood_data.shared.quality.policy import QualityPolicy, QualityRule
from flashflood_data.shared.spark.quality import (
    SparkQualityOutcome,
    SparkQualityRule,
    SparkSeverity,
    apply_quality_plan,
    compile_quality_plan,
)

if TYPE_CHECKING:
    from flashflood_data.pipelines.silver_crossings.config import CrossingsConfig

DATASET = "silver.river_crossing"
_CANDIDATE = "record_kind = 'candidate'"
_RULES: dict[str, tuple[SparkSeverity, str]] = {
    "crossing_input_crs": ("fatal", "_crs_ok"),
    "crossing_input_version": ("fatal", "_versions_ok"),
    "crossing_aoi_unavailable": ("fatal", "TRUE"),
    "crossing_fk": ("fatal", "_references_ok"),
    "crossing_key_conflict": ("fatal", "_identity_ok"),
    "crossing_source_geometry": ("reject", "_source_geometry_ok"),
    "crossing_point_geometry": ("reject", "_point_geometry_ok"),
    "crossing_line_overlap": ("reject", "_no_overlap"),
    "crossing_type_evidence": ("reject", "_type_ok"),
    "crossing_unknown_type": ("warning", f"NOT ({_CANDIDATE}) OR crossing_type <> 'unknown'"),
    "crossing_conflicting_road_tags": (
        "warning",
        f"NOT ({_CANDIDATE}) OR tag_evidence <> 'tag_conflict'",
    ),
    "crossing_tunnel_road": ("warning", f"NOT ({_CANDIDATE}) OR tag_evidence <> 'tunnel'"),
    "crossing_reaches_share_location": ("warning", "_single_reach_at_location"),
    "crossing_no_accepted_rows": ("fatal", "TRUE"),
}
_DATASET_RULES = {"crossing_aoi_unavailable", "crossing_no_accepted_rows"}


def _policy_rules(policy: QualityPolicy) -> dict[str, QualityRule]:
    enabled = {rule.rule_id: rule for rule in policy.rules if rule.enabled}
    if (
        policy.layer != "silver"
        or policy.policy_name != "silver_river_crossings"
        or enabled.keys() != _RULES.keys()
        or any(rule.severity != _RULES[rule_id][0] for rule_id, rule in enabled.items())
    ):
        raise ValueError(
            "crossing policy must enable all approved rules with their required severity"
        )
    return enabled


def _source_lookup(frame: Any, kind: str, entity: str, version: str) -> Any:
    from pyspark.sql import functions as F

    values = ["geometry_wkb", "rejection_reason"]
    if kind == "road":
        values.extend(ROAD_EVIDENCE)
    return frame.groupBy(entity, version).agg(
        F.count("*").alias(f"_{kind}_records"),
        F.min(F.struct(*values)).alias(f"_{kind}_source"),
    )


def _source_present(kind: str) -> Any:
    from pyspark.sql import functions as F

    return F.coalesce(
        (F.col(f"_{kind}_records") == 1) & F.col(f"_{kind}_source.rejection_reason").isNull(),
        F.lit(False),
    )


def _distance_to_source(kind: str, config: CrossingsConfig) -> Any:
    from pyspark.sql import functions as F

    geometry = f"ST_Force2D(ST_GeomFromWKB(_{kind}_source.geometry_wkb))"
    # Locate the closest position before projecting. Projecting the original
    # vertices can move long segments away from a true intersection.
    nearest = metric_projection(f"ST_ClosestPoint({geometry}, _point)", config)
    return F.when(
        _source_present(kind) & F.col("_point").isNotNull(),
        F.expr(f"ST_Distance({metric_projection('_point', config)}, {nearest})"),
    )


def _key_conflicts(points: Any, config: CrossingsConfig) -> Any:
    from pyspark.sql import functions as F

    duplicates = (
        points.filter(F.col("_point").isNotNull())
        .select("crossing_id", "geometry_wkb", "_point")
        .distinct()
    )
    repeated_keys = (
        duplicates.groupBy("crossing_id").count().filter("count > 1").select("crossing_id")
    )
    repeated = duplicates.join(repeated_keys, "crossing_id").select(
        "crossing_id",
        "geometry_wkb",
        F.expr(metric_projection("_point", config)).alias("metric_point"),
    )
    return (
        repeated.alias("a")
        .join(
            repeated.alias("b"),
            F.expr(
                "a.crossing_id = b.crossing_id AND a.geometry_wkb < b.geometry_wkb "
                f"AND ST_Distance(a.metric_point, b.metric_point) > {config.tolerance_m}"
            ),
        )
        .select(F.col("a.crossing_id").alias("crossing_id"), F.lit(True).alias("_key_conflict"))
        .distinct()
    )


def _verified_candidates(
    candidates: Any,
    sources: tuple[Any, ...],
    versions: tuple[str | None, ...],
    config: CrossingsConfig,
    routing_aoi_wkb: bytes | None = None,
) -> Any:
    from pyspark.sql import functions as F

    road_lookup, river_lookup = (
        _source_lookup(source, *keys)
        for source, keys in zip(sources[:2], INPUT_KEYS[:2], strict=True)
    )
    if not config.include_osm_waterways:
        for key in OSM_KEYS:
            if key not in candidates.columns:
                candidates = candidates.withColumn(key, F.lit(None).cast("string"))
    points = candidates.distinct().withColumn(
        "_point",
        F.when(
            usable_wkb(F.col("geometry_wkb"), ("Point",)),
            F.expr("ST_Force2D(ST_GeomFromWKB(geometry_wkb))"),
        ),
    )
    x, y = canonical_coordinates("_point", config.coordinate_precision)
    points = points.withColumn("_canonical_x", x).withColumn("_canonical_y", y).persist()
    location_keys = ["_canonical_x", "_canonical_y"]
    reaches = (
        points.filter(F.col("_point").isNotNull())
        .groupBy(*location_keys)
        .agg(F.countDistinct("river_reach_id", "river_version").alias("_reach_count"))
    )
    joined = (
        points.join(road_lookup, list(PAIR_KEYS[:2]), "left")
        .join(river_lookup, list(PAIR_KEYS[2:]), "left")
        .join(_key_conflicts(points, config), "crossing_id", "left")
        .join(reaches, location_keys, "left")
        .crossJoin(F.broadcast(basin_area(sources[2], routing_aoi_wkb).select("_aoi")))
    )
    is_hydro = F.col("river_reach_id").isNotNull()
    hydro_reference = _source_present("river") & (
        F.col("waterway_osm_id").isNull() & F.col("waterway_object_id").isNull()
    )
    osm_reference = F.lit(False)
    waterway_distance = _distance_to_source("river", config)
    if config.include_osm_waterways:
        osm_lookup = _source_lookup(sources[3], *OSM_INPUT_KEYS)
        joined = joined.join(osm_lookup, list(OSM_KEYS), "left")
        pinned_road_object = F.col("_road_source.source_object_id")
        osm_reference = (
            _source_present("osm")
            & F.col("waterway_object_id").eqNullSafe(pinned_road_object)
            & F.col("source_object_id").eqNullSafe(pinned_road_object)
        )
        waterway_distance = F.when(is_hydro, waterway_distance).otherwise(
            _distance_to_source("osm", config)
        )
    references_ok = _source_present("road") & F.when(is_hydro, hydro_reference).otherwise(
        osm_reference
    )
    expected_type, expected_evidence = tag_classification(
        *(F.col(f"_road_source.{tag}") for tag in ROAD_EVIDENCE[:3])
    )
    road_version, river_version, basin_version = versions
    return joined.select(
        *OUTPUT_COLUMNS,
        *ROAD_EVIDENCE,
        "basin_version",
        "tag_evidence",
        F.expr("ST_X(_point)").alias("crossing_longitude"),
        F.expr("ST_Y(_point)").alias("crossing_latitude"),
        F.lit("candidate").alias("record_kind"),
        F.lit(None).cast("string").alias("rejection_reason"),
        F.col("crs").eqNullSafe(config.target_crs).alias("_crs_ok"),
        (
            F.col("road_version").eqNullSafe(road_version)
            & F.col("river_version").eqNullSafe(river_version)
            & F.col("basin_version").eqNullSafe(basin_version)
            & F.col("geometry_processing_version").eqNullSafe(config.geometry_processing_version)
        ).alias("_versions_ok"),
        references_ok.alias("_references_ok"),
        (
            F.col("crossing_id").isNotNull()
            & (F.col("_point").isNull() | F.col("crossing_id").eqNullSafe(crossing_key()))
            & ~F.coalesce("_key_conflict", F.lit(False))
        ).alias("_identity_ok"),
        (
            F.col("_point").isNotNull()
            & F.expr("ST_Covers(_aoi, _point)")
            & (
                ~references_ok
                | (
                    (_distance_to_source("road", config) <= config.tolerance_m)
                    & (waterway_distance <= config.tolerance_m)
                )
            )
        ).alias("_point_geometry_ok"),
        (
            ~references_ok
            | (
                F.col("crossing_type").eqNullSafe(expected_type)
                & F.col("tag_evidence").eqNullSafe(expected_evidence)
                & F.col("deck_height_m").isNull()
                & (is_hydro | expected_type.isin("bridge", "ford") | F.lit(routing_aoi_wkb is not None))
            )
        ).alias("_type_ok"),
        (~is_hydro | (F.coalesce("_reach_count", F.lit(0)) <= 1)).alias(
            "_single_reach_at_location"
        ),
    )


def _verified_sources(
    inputs: tuple[Any, ...],
    config: CrossingsConfig,
    input_versions: tuple[str, str, str] | None,
) -> tuple[tuple[Any, ...], tuple[str | None, ...], Any, int]:
    from pyspark.sql import functions as F

    if len(inputs) != len(INPUT_KEYS) + int(config.include_osm_waterways):
        raise ValueError("Crossing quality inputs do not match the configured waterway sources")
    sources = tuple(
        prepare_source(frame, *keys, config.target_crs).persist()
        for frame, keys in zip(inputs[:3], INPUT_KEYS, strict=True)
    )
    summaries = [
        source.agg(
            F.min(version).alias("version"),
            F.count("*").alias("rows"),
            F.count_if(F.col("rejection_reason").isNull()).alias("usable_rows"),
        ).withColumn("kind", F.lit(kind))
        for source, (kind, _, version) in zip(sources, INPUT_KEYS, strict=True)
    ]
    summary = {row.kind: row for row in reduce(lambda a, b: a.unionByName(b), summaries).collect()}
    versions = tuple(input_versions or tuple(summary[kind].version for kind, _, _ in INPUT_KEYS))
    errors = []
    for source, (kind, _, version), expected in zip(sources, INPUT_KEYS, versions, strict=True):
        if not summary[kind].rows:
            errors.append(
                source.sparkSession.range(1).select(
                    F.lit(kind).alias("record_kind"),
                    F.lit(expected).cast("string").alias(version),
                    F.lit("crossing_input_version").alias("rejection_reason"),
                )
            )
        errors.append(
            source.withColumn(
                "rejection_reason",
                F.when(
                    ~F.col(version).eqNullSafe(expected), F.lit("crossing_input_version")
                ).otherwise(F.col("rejection_reason")),
            )
            .filter(F.col("rejection_reason").isNotNull())
            .withColumn("record_kind", F.lit(kind))
        )
    if config.include_osm_waterways:
        osm_source = prepare_source(inputs[3], *OSM_INPUT_KEYS, config.target_crs).persist()
        sources = (*sources, osm_source)
        errors.append(
            osm_source.filter(F.col("rejection_reason").isNotNull()).withColumn(
                "record_kind", F.lit("osm")
            )
        )
    source_rejected = reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), errors)
    return (
        sources,
        versions,
        source_rejected.withColumn(
            "geometry_processing_version", F.lit(config.geometry_processing_version)
        ),
        int(summary["basin"].usable_rows),
    )


def _rejected_facts(rejected: Any) -> Any:
    from pyspark.sql import functions as F

    flags = {
        "_crs_ok": "crossing_input_crs",
        "_versions_ok": "crossing_input_version",
        "_references_ok": "crossing_fk",
        "_source_geometry_ok": "crossing_source_geometry",
        "_no_overlap": "crossing_line_overlap",
    }
    return rejected.select(
        "*",
        *(
            (~F.col("rejection_reason").eqNullSafe(reason)).alias(field)
            for field, reason in flags.items()
        ),
    )


def _dataset_finding(
    rule: QualityRule,
    *,
    failed: bool,
    observed: dict[str, int],
    expected: dict[str, int],
    rows: int,
) -> QualityFinding:
    return QualityFinding(
        rule_id=rule.rule_id,
        rule_version=rule.rule_version,
        severity=rule.severity,
        status="failed" if failed else "passed",
        scope_key=DATASET,
        observed_value=observed,
        expected_value=expected,
        failed_row_count=rows,
    )


def evaluate_crossings(
    candidates: Any,
    rejected: Any,
    inputs: tuple[Any, ...],
    config: CrossingsConfig,
    policy: QualityPolicy,
    *,
    pipeline_run_id: str,
    input_versions: tuple[str, str, str] | None = None,
    routing_aoi_wkb: bytes | None = None,
) -> SparkQualityOutcome:
    """Recheck candidate relations and keep independent evidence on fatal outcomes."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    policy_rules = _policy_rules(policy)
    sources, versions, source_rejected, usable_basins = _verified_sources(
        inputs, config, input_versions
    )
    verified = (
        _verified_candidates(candidates, sources, versions, config, routing_aoi_wkb)
        .withColumn("_source_geometry_ok", F.lit(True))
        .withColumn("_no_overlap", F.lit(True))
    )
    rejected = _rejected_facts(
        rejected.unionByName(source_rejected, allowMissingColumns=True).distinct()
    ).select(
        "*",
        *(
            F.lit(True).alias(field)
            for field in (
                "_identity_ok",
                "_point_geometry_ok",
                "_type_ok",
                "_single_reach_at_location",
            )
        ),
    )
    records = verified.unionByName(rejected, allowMissingColumns=True)
    evidence_columns = tuple(name for name in records.columns if not name.startswith("_"))
    records = records.withColumn(
        "_quarantine_key", F.sha2(F.to_json(F.struct(*sorted(evidence_columns))), 256)
    ).persist()
    # Shared row partitioning preserves quarantine IDs. Crossing also keeps rows
    # that trigger a fatal rule, so apply dispositions before blocking publication.
    row_rules = [
        SparkQualityRule(
            rule_id,
            policy_rules[rule_id].rule_version,
            "reject" if severity == "fatal" else severity,
            predicate,
        )
        for rule_id, (severity, predicate) in _RULES.items()
        if rule_id not in _DATASET_RULES
    ]
    partition = apply_quality_plan(
        records,
        compile_quality_plan(row_rules),
        pipeline_run_id=pipeline_run_id,
        dataset_id=DATASET,
        key_fields=("_quarantine_key",),
    )
    findings = tuple(
        replace(finding, severity=_RULES[finding.rule_id][0]) for finding in partition.findings
    )
    aoi_finding = _dataset_finding(
        policy_rules["crossing_aoi_unavailable"],
        failed=usable_basins == 0,
        observed={"usable_basins": usable_basins},
        expected={"minimum_usable_basins": 1},
        rows=0,
    )
    accepted = partition.accepted.filter(F.expr(_CANDIDATE))
    blocked = aoi_finding.status == "failed" or any(
        finding.severity == "fatal" and finding.status == "failed" for finding in findings
    )
    has_rejections = any(
        finding.failed_row_count for finding in findings if finding.severity == "reject"
    )
    all_rejected = not blocked and has_rejections and accepted.limit(1).count() == 0
    all_rejected_count = partition.rejected.count() if all_rejected else 0
    no_accepted_finding = _dataset_finding(
        policy_rules["crossing_no_accepted_rows"],
        failed=all_rejected,
        observed={"failed_batch_rejected_rows": all_rejected_count},
        expected={"minimum_accepted_rows_when_rejections_exist": 1},
        rows=all_rejected_count,
    )
    blocked |= all_rejected
    if blocked:
        accepted = accepted.limit(0)
    else:
        accepted = (
            accepted.withColumn(
                "quality_status",
                F.when(
                    (F.col("crossing_type") == "unknown") | ~F.col("_single_reach_at_location"),
                    "warning",
                ).otherwise("passed"),
            )
            .withColumn(
                "_key_rank",
                F.row_number().over(Window.partitionBy("crossing_id").orderBy("geometry_wkb")),
            )
            .filter(F.col("_key_rank") == 1)
        )
    return SparkQualityOutcome(
        accepted=accepted.select(*OUTPUT_COLUMNS),
        rejected=partition.rejected.select(
            *evidence_columns, "_dq_rejection_id", "_dq_rule_ids", "_dq_source_record_key"
        ),
        findings=(*findings, aoi_finding, no_accepted_finding),
        blocked=blocked,
        quality_status="failed" if blocked else partition.quality_status,
    )
