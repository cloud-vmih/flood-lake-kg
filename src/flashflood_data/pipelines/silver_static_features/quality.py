"""Spark policy for published terrain and explicit incomplete feature groups."""

from flashflood_data.shared.spark.quality import SparkQualityRule, compile_quality_plan

POLICY_ID = "silver_static_features-v1"
FEATURE_KEYS = ("basin_id", "basin_version", "feature_build_version")
LINEAGE_KEYS = (*FEATURE_KEYS, "object_id", "role")


def terrain_quality_plan(feature_groups=("terrain",), min_coverage=0.99):
    if not 0 < min_coverage <= 1:
        raise ValueError("coverage threshold must be in (0, 1]")
    rules = [
        SparkQualityRule("static_basin_exists", "v1", "fatal", "_basin_exists"),
        SparkQualityRule(
            "terrain_values_valid", "v2", "reject",
            "elevation_min_m IS NOT NULL AND NOT isnan(elevation_min_m) "
            "AND elevation_mean_m IS NOT NULL AND NOT isnan(elevation_mean_m) "
            "AND elevation_max_m IS NOT NULL AND NOT isnan(elevation_max_m) "
            "AND abs(elevation_min_m) < CAST('Infinity' AS DOUBLE) "
            "AND abs(elevation_mean_m) < CAST('Infinity' AS DOUBLE) "
            "AND abs(elevation_max_m) < CAST('Infinity' AS DOUBLE) "
            "AND elevation_min_m <= elevation_mean_m AND elevation_mean_m <= elevation_max_m "
            "AND relief_m IS NOT NULL AND NOT isnan(relief_m) "
            "AND relief_m >= 0 AND relief_m < CAST('Infinity' AS DOUBLE) "
            "AND slope_mean_deg IS NOT NULL AND NOT isnan(slope_mean_deg) "
            "AND slope_mean_deg BETWEEN 0 AND 90 "
            "AND slope_p90_deg IS NOT NULL AND NOT isnan(slope_p90_deg) "
            "AND slope_p90_deg BETWEEN 0 AND 90",
        ),
        SparkQualityRule(
            "terrain_coverage_valid", "v1", "reject", f"dem_coverage_fraction BETWEEN {min_coverage} AND 1.0",
        ),
        SparkQualityRule(
            "static_all_groups_complete", "v1", "warning",
            # The full task also requires soil, landcover and hydrology.
            # They are not computed yet; never label terrain-only rows complete.
            "FALSE",
        ),
    ]
    if "soil" in feature_groups:
        rules.extend((
            SparkQualityRule("soil_coverage_valid", "v1", "reject", f"soil_coverage_fraction BETWEEN {min_coverage} AND 1.0"),
            SparkQualityRule(
                "soil_values_valid", "v1", "reject",
                "soil_clay_pct_0_30 BETWEEN 0 AND 100 AND soil_sand_pct_0_30 BETWEEN 0 AND 100 "
                "AND soil_silt_pct_0_30 BETWEEN 0 AND 100 AND coarse_fragments_pct_0_30 BETWEEN 0 AND 100 "
                "AND bulk_density_kg_dm3_0_30 > 0 AND bulk_density_kg_dm3_0_30 < 3 "
                "AND soil_organic_carbon_gkg_0_30 BETWEEN 0 AND 1000 "
                "AND field_capacity_m3m3_0_30 BETWEEN 0 AND 1 "
                "AND wilting_point_m3m3_0_30 BETWEEN 0 AND 1 "
                "AND awc_m3m3_0_30 BETWEEN 0 AND 1 "
                "AND soil_uncertainty_ratio >= 0 AND soil_uncertainty_ratio < CAST('Infinity' AS DOUBLE)",
            ),
        ))
    if "landcover" in feature_groups:
        rules.append(SparkQualityRule(
            "landcover_coverage_valid", "v1", "reject",
            f"landcover_coverage_fraction BETWEEN {min_coverage} AND 1.0 "
            "AND forest_pct BETWEEN 0 AND 100 AND cropland_pct BETWEEN 0 AND 100 "
            "AND artificial_surface_pct BETWEEN 0 AND 100 AND wetland_pct BETWEEN 0 AND 100",
        ))
    if "hydrology" in feature_groups:
        rules.append(SparkQualityRule(
            "hydrology_values_valid", "v1", "reject",
            "hydrology_status = 'passed' AND "
            f"hydrology_coverage_fraction BETWEEN {min_coverage} AND 1.0 "
            "AND longest_flow_path_m > 0 AND main_channel_slope_m_m > 0 "
            "AND tc_hours > 0 AND tc_hours < CAST('Infinity' AS DOUBLE) "
            "AND outlet_lon BETWEEN -180 AND 180 AND outlet_lat BETWEEN -90 AND 90",
        ))
    return compile_quality_plan(rules)
