"""Dependency-free table definitions for the Spark and Iceberg runtimes."""

GOLD_ROAD_SCHEMAS = {
    ("gold", "road_scenario"): """
        scenario_id string !
        road_version string !
        routing_profile_version string !
        access_build_version string !
        vehicle_profile_id string !
        assessment_set_id string ?
        scenario_mode string !
        as_of_time timestamp !
        valid_time timestamp !
        unknown_risk_weight double !
        risk_factor double !
        input_document_json json !
    """,
    ("gold", "road_disruption_scenario"): """
        scenario_id string !
        road_edge_id string !
        road_version string !
        routing_profile_version string !
        valid_time timestamp !
        direction string !
        assessment_set_id string ?
        risk_penalty double ?
        passable boolean ?
        passability_state string !
        evidence_id string ?
        travel_time_multiplier double !
        risk_cost_multiplier double !
        quality_status string !
    """,
    ("gold", "settlement_accessibility"): """
        scenario_id string !
        access_point_id string !
        destination_group string !
        road_version string !
        access_build_version string !
        valid_time timestamp !
        access_status string !
        baseline_destination_id string ?
        scenario_destination_id string ?
        baseline_distance_m double ?
        scenario_distance_m double ?
        baseline_travel_time_s double ?
        scenario_travel_time_s double ?
        quality_status string !
    """,
    ("gold", "evacuation_route"): """
        route_id string !
        scenario_id string !
        road_version string !
        routing_profile_version string !
        origin_point_id string !
        destination_point_id string !
        route_mode string !
        valid_time timestamp !
        length_m double !
        travel_time_s double ?
        cost_value double !
        cost_unit string !
        ordered_edge_refs_json json !
        safety_status string !
    """,
}

ROAD_STATUS_SCHEMAS = {
    ("bronze", "road_status_raw"): """
        object_id string !
        source_row_number int !
        source_id string !
        source_object_uri string !
        source_checksum string !
        available_at timestamp !
        provider_record_id string ?
        payload_json json !
        ingest_run_id string !
    """,
    ("silver", "road_status_evidence"): """
        evidence_id string !
        match_version string !
        road_edge_id string ?
        road_version string ?
        crossing_id string ?
        direction string ?
        vehicle_profile_id string ?
        status string !
        valid_from timestamp !
        valid_to timestamp ?
        available_at timestamp !
        review_status string !
        source_id string !
        source_object_id string !
        source_object_uri string !
        source_record_id string ?
        source_row_number int !
        confidence double ?
        match_reason string !
        pipeline_run_id string !
    """,
}

ACCESS_SCHEMAS = {
    ("silver", "road_access_point"): """
        access_point_id string !
        road_version string !
        access_build_version string !
        point_type string !
        name string ?
        destination_group string ?
        facility_type string ?
        source_feature_id string !
        source_object_id string ?
        source_version string !
        position_method string !
        geometry_wkb binary !
        crs string !
        road_edge_id string ?
        edge_fraction double ?
        snap_distance_m double ?
        snap_status string !
        quality_status string !
        entry_reference string ?
        is_verified_evacuation_site boolean !
        pipeline_run_id string !
        settlement_id string ?
        settlement_version string ?
        facility_id string ?
        facility_version string ?
    """,
}

PROFILE_SCHEMAS = {
    ("silver", "road_edge_terrain"): """
        road_edge_id string !
        road_version string !
        terrain_version string !
        road_length_m double !
        start_elevation_m double ?
        end_elevation_m double ?
        ascent_m double ?
        descent_m double ?
        forward_uphill_grade_p95_pct double ?
        reverse_uphill_grade_p95_pct double ?
        dem_sample_count int !
        dem_valid_sample_count int !
        dem_supported_length_m double !
        dem_coverage_fraction double !
        mountain_fraction double ?
        mountain_coverage_fraction double !
        road_snapshot_id long !
        dem_coverage_snapshot_id long !
        mountain_coverage_snapshot_id long !
        profile_samples_json json ?
        quality_flags list_string !
    """,
    ("silver", "road_edge_travel_profile"): """
        road_edge_id string !
        road_version string !
        direction string !
        vehicle_profile_id string !
        routing_profile_version string !
        terrain_version string !
        access_status string !
        base_speed_kmh double ?
        base_travel_time_s double ?
        adjusted_travel_time_s double ?
        speed_source string ?
        adjustment_sources list_string !
        quality_flags list_string !
    """,
}
