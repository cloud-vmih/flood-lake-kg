"""Physical contract for immutable Gold rainfall and soil-moisture reference sets."""

REFERENCE = "gold.basin_scs_cn_reference"
REFERENCE_TABLE = tuple(REFERENCE.split("."))
REFERENCE_SCHEMAS = {
    REFERENCE_TABLE: """
        reference_id string !
        reference_set_id string !
        basin_id string !
        basin_version string !
        reference_kind string !
        window_hours int !
        season string !
        run_mode string !
        rain_source_policy_id string !
        reference_start timestamp !
        reference_end timestamp !
        as_of_time timestamp !
        weather_snapshot_id long !
        minimum_weather_coverage double !
        minimum_reference_coverage double !
        minimum_samples long !
        sample_count long !
        expected_count long !
        coverage_fraction double !
        p99_mm double ?
        q33_m3m3 double ?
        q67_m3m3 double ?
        quality_status string !
        pipeline_run_id string !
        reference_set_kind string ?
        source_profile_json string ?
        p95_mm double ?
        artifact_sha256 string ?
        cn_build_version string ?
        independent_storm_count long ?
        tail_sample_count long ?
        tail_storm_count long ?
        stable_within_factor_two boolean ?
        quality_flags_json string ?
        selection_end timestamp ?
    """,
}
