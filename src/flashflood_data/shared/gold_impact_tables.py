"""Physical Iceberg contracts for Gold Impact and its published release."""

RELEASE = ("meta", "risk_release_manifest")
BASIN_IMPACT = ("gold", "basin_impact")
ROAD_IMPACT = ("gold", "road_segment_impact")
ACCESSIBILITY = ("gold", "release_settlement_accessibility")
IMPACT_TABLES = (BASIN_IMPACT, ROAD_IMPACT, ACCESSIBILITY)

GOLD_IMPACT_KEYS = {
    RELEASE: ("release_id",),
    BASIN_IMPACT: ("release_id", "target_time", "basin_id", "basin_version"),
    ROAD_IMPACT: (
        "release_id", "target_time", "road_edge_id", "road_version", "direction",
        "vehicle_profile_id",
    ),
    ACCESSIBILITY: (
        "release_id", "target_time", "access_point_id", "destination_group", "vehicle_profile_id",
    ),
}

GOLD_IMPACT_SCHEMAS = {
    RELEASE: """
        release_id string !
        fact_digest string !
        scope_id string !
        run_mode string !
        product_view string !
        generation long !
        target_times list_timestamp !
        as_of_time timestamp !
        road_status_time timestamp !
        published_at timestamp !
        freshness_deadline timestamp !
        assessment_set_ids list_string !
        basin_version string !
        graph_version string !
        road_version string !
        routing_aoi_version string !
        routing_profile_version string !
        access_build_version string !
        routing_policy_id string !
        input_snapshot_refs json !
        output_snapshot_refs json !
        coverage_summary json !
        coverage_ref string !
        coverage_sha256 string !
        pipeline_run_id string !
        status string !
        simulation_id string ?
        assessment_window_refs json ?
    """,
    BASIN_IMPACT: """
        release_id string !
        target_time timestamp !
        basin_id string !
        basin_version string !
        assessment_id string ?
        impact_status string !
        population_estimate double ?
        population_coverage_ratio double ?
        facility_count long ?
        crossing_count long ?
        road_length_m double ?
        facility_ids list_string ?
        coverage_summary json !
        method_version string !
        reason_codes list_string !
        evidence_refs json !
    """,
    ROAD_IMPACT: """
        release_id string !
        target_time timestamp !
        road_edge_id string !
        road_version string !
        direction string !
        vehicle_profile_id string !
        field_status string ?
        hazard_flags list_string !
        contributing_basin_ids list_string !
        closure_evidence_ids list_string !
        coverage_ratio double ?
        reason_codes list_string !
        evidence_refs json !
        valid_from timestamp ?
        valid_to timestamp ?
        routing_policy_id string !
    """,
    ACCESSIBILITY: """
        release_id string !
        target_time timestamp !
        access_point_id string !
        destination_group string !
        vehicle_profile_id string !
        access_status string !
        comparison_metric string !
        baseline_destination_id string ?
        candidate_destination_id string ?
        baseline_distance_m double ?
        candidate_distance_m double ?
        baseline_travel_time_s double ?
        candidate_travel_time_s double ?
        delta_travel_time_s double ?
        coverage_summary json !
        reason_codes list_string !
        evidence_refs json !
    """,
}
