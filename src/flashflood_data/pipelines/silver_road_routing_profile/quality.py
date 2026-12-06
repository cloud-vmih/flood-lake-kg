"""Spark quality rules and part-per-edge/part-per-kilometre coverage evidence."""

from flashflood_data.pipelines.silver_road_routing_profile.plan import TERRAIN
from flashflood_data.shared.quality.models import QualityFinding
from flashflood_data.shared.spark.quality import SparkQualityRule, compile_quality_plan


def _positive(column):
    return f"({column} > 0 AND {column} < CAST('Infinity' AS DOUBLE))"


def _finite_or_missing(column, *, nonnegative=False):
    lower_bound = f"{column} >= 0 AND " if nonnegative else ""
    return f"({column} IS NULL OR ({lower_bound}abs({column}) < CAST('Infinity' AS DOUBLE)))"


def quality_plan(table):
    if table == TERRAIN:
        rules = (
            (
                "road_terrain_geometry",
                "reject",
                f"{_positive('road_length_m')} AND NOT array_contains(quality_flags, 'unsupported_road_geometry')",
            ),
            (
                "road_terrain_coverage",
                "reject",
                (
                    "dem_coverage_fraction BETWEEN 0 AND 1 AND mountain_coverage_fraction BETWEEN 0 AND 1 "
                    "AND ((mountain_coverage_fraction = 0 AND mountain_fraction IS NULL) OR "
                    "(mountain_coverage_fraction > 0 AND mountain_fraction IS NOT NULL AND "
                    "mountain_fraction BETWEEN 0 AND 1)) "
                    "AND dem_sample_count >= dem_valid_sample_count AND dem_valid_sample_count >= 0"
                ),
            ),
            (
                "road_terrain_numeric",
                "reject",
                " AND ".join(
                    [
                        *(
                            _finite_or_missing(field)
                            for field in ("start_elevation_m", "end_elevation_m")
                        ),
                        *(
                            _finite_or_missing(field, nonnegative=True)
                            for field in (
                                "ascent_m",
                                "descent_m",
                                "forward_uphill_grade_p95_pct",
                                "reverse_uphill_grade_p95_pct",
                                "dem_supported_length_m",
                            )
                        ),
                    ]
                ),
            ),
            (
                "road_terrain_missing",
                "warning",
                "dem_coverage_fraction > 0 AND mountain_coverage_fraction > 0",
            ),
        )
    else:
        rules = (
            (
                "road_travel_direction",
                "reject",
                (
                    "direction IN ('forward', 'reverse') AND "
                    "access_status IN ('allowed', 'prohibited', 'unknown')"
                ),
            ),
            ("road_travel_foreign_keys", "reject", "_road_present AND _terrain_present"),
            (
                "road_travel_numeric",
                "reject",
                (
                    f"{_positive('_road_length_m')} AND "
                    f"(base_speed_kmh IS NULL OR ({_positive('base_speed_kmh')} AND speed_source IS NOT NULL)) "
                    "AND ("
                    "((access_status != 'allowed' OR base_speed_kmh IS NULL) "
                    "AND base_travel_time_s IS NULL AND adjusted_travel_time_s IS NULL) OR "
                    f"(access_status = 'allowed' AND base_speed_kmh IS NOT NULL "
                    f"AND {_positive('base_travel_time_s')} AND {_positive('adjusted_travel_time_s')} "
                    "AND adjusted_travel_time_s >= base_travel_time_s))"
                ),
            ),
            (
                "road_travel_missing",
                "warning",
                "access_status = 'prohibited' OR (access_status = 'allowed' AND base_travel_time_s IS NOT NULL)",
            ),
        )
    return compile_quality_plan(
        tuple(
            SparkQualityRule(rule_id, "v1", severity, predicate)
            for rule_id, severity, predicate in rules
        )
    )


def terrain_coverage_finding(frame):
    from pyspark.sql import functions as F

    aggregate = (
        frame.agg(
            F.count("*").alias("edge_count"),
            F.sum("road_length_m").alias("road_m"),
            *[
                F.sum(F.when(F.col(f"{category}_coverage_fraction") > 0, 1).otherwise(0)).alias(
                    f"{category}_covered_edges"
                )
                for category in ("dem", "mountain")
            ],
            *[
                F.sum(F.col("road_length_m") * F.col(f"{category}_coverage_fraction")).alias(
                    f"{category}_covered_m"
                )
                for category in ("dem", "mountain")
            ],
        )
        .first()
        .asDict()
    )
    road_m = aggregate.pop("road_m") or 0.0
    aggregate["road_km"] = road_m / 1000
    for category in ("dem", "mountain"):
        covered = aggregate.pop(f"{category}_covered_m") or 0.0
        aggregate[f"{category}_covered_km"] = covered / 1000
        aggregate[f"{category}_covered_length_fraction"] = covered / road_m if road_m else None
        aggregate[f"{category}_covered_edge_fraction"] = (
            aggregate[f"{category}_covered_edges"] / aggregate["edge_count"] if road_m else None
        )
    return QualityFinding("road_terrain_coverage_summary", "passed", "info", aggregate)
