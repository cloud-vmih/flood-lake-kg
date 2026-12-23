"""Physical Arrow schemas for contracted Iceberg tables across lakehouse layers."""

import pyarrow as pa

from flashflood_data.shared.gold_assessment_tables import GOLD_ASSESSMENT_SCHEMAS
from flashflood_data.shared.gold_impact_tables import GOLD_IMPACT_SCHEMAS
from flashflood_data.shared.gold_replay_tables import GOLD_REPLAY_SCHEMAS
from flashflood_data.shared.gold_scs_cn_reference_tables import REFERENCE_SCHEMAS
from flashflood_data.shared.road_tables import (
    ACCESS_SCHEMAS,
    GOLD_ROAD_SCHEMAS,
    PROFILE_SCHEMAS,
    ROAD_STATUS_SCHEMAS,
)
from flashflood_data.storage.iceberg import source_objects_arrow_schema

_TYPES = {
    "string": pa.string(),
    "json": pa.string(),
    "int": pa.int32(),
    "long": pa.int64(),
    "float": pa.float32(),
    "double": pa.float64(),
    "boolean": pa.bool_(),
    "timestamp": pa.timestamp("us", tz="UTC"),
    "date": pa.date32(),
    "binary": pa.binary(),
    "bbox": pa.list_(pa.float64()),
    "list_long": pa.list_(pa.int64()),
    "list_float": pa.list_(pa.float32()),
    "list_string": pa.list_(pa.string()),
    "list_timestamp": pa.list_(pa.timestamp("us", tz="UTC")),
}

_POPULATION_ROLLUP_FIELDS = """
    build_signature string !
    source_id string !
    source_grid_version string !
    population_version string !
    reference_year int !
    population_count long ?
    region_area_m2 double !
    grid_covered_area_m2 double !
    valid_population_area_m2 double !
    coverage_fraction double !
"""

BRONZE_KEYS: dict[str, tuple[str, ...]] = {
    "basin_polygon_raw": ("source_feature_id",),
    "river_reach_raw": ("source_feature_id",),
    "admin_boundary_raw": ("source_feature_id",),
    "osm_feature_raw": ("osm_type", "osm_id"),
    "geonames_place_raw": ("geoname_id",),
    "raster_coverage": ("band_or_layer",),
    "historical_event_raw": ("source_record_id",),
    "news_article_raw": ("article_key",),
    "road_status_raw": ("source_row_number",),
    "weather_raster_slice": (
        "source_grid_version",
        "spatial_scope_id",
        "variable",
        "vertical_level",
        "source_cycle_id",
        "valid_time",
        "window_start",
        "window_end",
        "source_revision",
    ),
}


def _schema(definition: str) -> pa.Schema:
    fields = []
    for line in definition.strip().splitlines():
        name, kind, required = line.split()
        fields.append(pa.field(name, _TYPES[kind], nullable=required != "!"))
    return pa.schema(fields)


_DEFINITIONS = {
    ("bronze", "openweather_minutely_forecast"): """
        location_id string !
        forecast_revision_id string !
        valid_start timestamp !
        valid_end timestamp !
        rain_raw double !
        raw_unit string !
        rain_rate_mm_h double !
        issued_at timestamp ?
        retrieved_at timestamp !
        object_id string !
        quality_status string !
    """,
    ("silver", "basin_monitoring_point"): """
        basin_id string !
        basin_version string !
        sampling_version string !
        location_id string !
        latitude double !
        longitude double !
        weight double !
    """,
    ("silver", "basin_minutely_forecast"): """
        basin_id string !
        basin_version string !
        sampling_version string !
        forecast_set_id string !
        valid_start timestamp !
        valid_end timestamp !
        rain_rate_mm_h double ?
        rainfall_mm double ?
        point_coverage_fraction double !
        forecast_revision_refs json !
        quality_status string !
    """,
    **GOLD_ASSESSMENT_SCHEMAS,
    ("gold", "forecast_rainfall_outlook"): """
        outlook_id string !
        scope_id string !
        source_id string !
        basin_id string !
        basin_version string !
        location_id string ?
        sampling_version string ?
        model_run_time timestamp ?
        available_at timestamp !
        window_start timestamp !
        window_end timestamp !
        window_hours int !
        source_revisions list_string !
        rainfall_mm double ?
        coverage_fraction double ?
        threshold_mm double ?
        exceeds boolean ?
        status string !
        reference_version string !
        policy_version string !
    """,
    **GOLD_IMPACT_SCHEMAS,
    **GOLD_REPLAY_SCHEMAS,
    **REFERENCE_SCHEMAS,
    **GOLD_ROAD_SCHEMAS,
    **ROAD_STATUS_SCHEMAS,
    **ACCESS_SCHEMAS,
    **PROFILE_SCHEMAS,
    ("meta", "source_registry"): """
        source_id string !
        source_version string !
        provider string !
        dataset string !
        license_uri string ?
        coverage_ref string ?
        refresh_sla_minutes int ?
        valid_from timestamp !
        valid_to timestamp ?
    """,
    ("meta", "ingest_attempts"): """
        ingest_run_id string !
        source_id string !
        asset_id string !
        attempt_no int !
        request_fingerprint string !
        http_status int ?
        error_code string ?
        started_at timestamp !
        ended_at timestamp ?
        status string !
    """,
    ("meta", "api_usage"): """
        request_id string !
        budget_day date !
        source_id string !
        product string !
        location_id string !
        session_ids list_string !
        retry_of string ?
        request_fingerprint string !
        forecast_revision_id string ?
        reserved_at timestamp !
        sent_at timestamp ?
        finished_at timestamp ?
        http_status int ?
        usage_status string !
    """,
    ("meta", "pipeline_runs"): """
        pipeline_run_id string !
        orchestrator_run_id string ?
        job_name string !
        code_git_sha string ?
        image_digest string ?
        config_hash string !
        parameter_set_id string ?
        started_at timestamp !
        finished_at timestamp ?
        published_at timestamp ?
        status string !
        retry_count int !
        input_row_count long ?
        output_row_count long ?
        quality_result_json json ?
        metrics_json json ?
        error_code string ?
    """,
    ("meta", "table_snapshot_ref"): """
        pipeline_run_id string !
        table_name string !
        iceberg_snapshot_id long !
        role string !
        created_at timestamp !
        quality_status string !
    """,
    ("meta", "parameter_sets"): """
        parameter_set_id string !
        parameter_type string !
        method_version string !
        parameters_json json !
        beta double ?
        alpha_1h double ?
        valid_from timestamp !
        valid_to timestamp ?
        is_active boolean !
    """,
    ("meta", "dataset_registry"): """
        dataset_id string !
        contract_version string !
        layer string !
        description string !
        owner string !
        source_id string ?
        schema_ref string !
        data_classification string !
        license_id string ?
        retention_policy_ref string !
        freshness_sla_minutes int ?
        quality_policy_id string !
        access_policy_ref string !
        valid_from timestamp !
        valid_to timestamp ?
    """,
    ("meta", "quality_results"): """
        pipeline_run_id string !
        check_phase string !
        dataset_id string !
        rule_id string !
        rule_version string !
        scope_key string !
        severity string !
        status string !
        observed_value_json json ?
        expected_value_json json ?
        failed_row_count long ?
        sample_uri string ?
        snapshot_table string ?
        snapshot_id long ?
        checked_at timestamp !
    """,
    ("meta", "lineage_edges"): """
        lineage_edge_id string !
        pipeline_run_id string !
        input_kind string !
        input_object_id string ?
        input_table string ?
        input_snapshot_id long ?
        output_table string !
        output_snapshot_id long !
        transform_role string !
        mapping_version string ?
        created_at timestamp !
    """,
    ("meta", "ingest_watermarks"): """
        source_id string !
        product string !
        stream_id string !
        spatial_scope_id string !
        cursor_time timestamp !
        last_safe_end timestamp !
        last_run_id string !
        status string !
        updated_at timestamp !
        detail_json json !
    """,
    ("meta", "object_lifecycle"): """
        object_id string !
        retention_class string !
        storage_status string !
        expires_at timestamp ?
        bronze_snapshot_id long ?
        quality_status string !
        lineage_edge_id string ?
        deleted_at timestamp ?
        last_checked_at timestamp !
        reason string ?
    """,
    ("quarantine", "rejected_objects"): """
        rejection_id string !
        pipeline_run_id string !
        layer string !
        target_dataset_id string !
        source_id string ?
        object_id string ?
        input_table string ?
        input_snapshot_id long ?
        scope_key string !
        quality_policy_id string !
        rule_id string !
        rule_version string !
        reason_code string !
        detail_json json !
        evidence_uri string ?
        rejected_at timestamp !
    """,
    ("quarantine", "rejected_rows"): """
        rejection_id string !
        pipeline_run_id string !
        layer string !
        target_dataset_id string !
        object_id string ?
        input_table string ?
        input_snapshot_id long ?
        source_record_key string !
        quality_policy_id string !
        rule_ids list_string !
        reason_codes_json json !
        record_json json ?
        record_uri string ?
        parser_version string ?
        rejected_at timestamp !
    """,
    ("bronze", "basin_polygon_raw"): """
        object_id string !
        source_feature_id string !
        source_id string !
        source_fields_json json !
        geometry_wkb binary !
        crs string !
        bbox_wgs84 bbox !
        ingest_run_id string !
        parser_version string !
        quality_status string !
    """,
    ("bronze", "river_reach_raw"): """
        object_id string !
        source_feature_id string !
        source_fields_json json !
        geometry_wkb binary !
        crs string !
        bbox_wgs84 bbox !
        ingest_run_id string !
        parser_version string !
        quality_status string !
    """,
    ("bronze", "admin_boundary_raw"): """
        object_id string !
        source_feature_id string !
        source_id string !
        source_fields_json json !
        geometry_wkb binary !
        crs string !
        bbox_wgs84 bbox !
        ingest_run_id string !
        parser_version string !
        quality_status string !
    """,
    ("bronze", "osm_feature_raw"): """
        object_id string !
        osm_type string !
        osm_id string !
        tags_json json !
        geometry_wkb binary ?
        crs string ?
        bbox_wgs84 bbox ?
        ingest_run_id string !
        parser_version string !
        quality_status string !
        osm_node_refs list_long ?
    """,
    ("bronze", "geonames_place_raw"): """
        object_id string !
        geoname_id string !
        name string !
        ascii_name string ?
        feature_class string !
        feature_code string !
        country_code string !
        admin1_code string ?
        admin2_code string ?
        longitude double !
        latitude double !
        crs string !
        bbox_wgs84 bbox !
        source_modified_date date ?
        parser_version string !
        ingest_run_id string !
        quality_status string !
    """,
    ("silver", "dim_settlement"): """
        settlement_id string !
        settlement_version string !
        name string ?
        settlement_type string !
        geometry_wkb binary !
        crs string !
        commune_code string ?
        boundary_version string !
        basin_id string ?
        basin_version string ?
        source_id string !
        source_feature_id string !
        source_object_id string !
        source_refs json !
        quality_status string !
        pipeline_run_id string !
    """,
    ("bronze", "raster_coverage"): """
        object_id string !
        band_or_layer string !
        property string ?
        depth_interval string ?
        statistic string ?
        object_uri string !
        crs string !
        bbox_wgs84 bbox !
        resolution_x double !
        resolution_y double !
        nodata double ?
        dtype string !
        checksum string !
        ingest_run_id string !
        parser_version string !
        quality_status string !
    """,
    ("bronze", "historical_event_raw"): """
        object_id string !
        source_record_id string !
        source_document_id string ?
        event_text string ?
        original_fields_json json !
        source_valid_time string ?
        ingest_run_id string !
        parser_version string !
        quality_status string !
    """,
    ("bronze", "news_article_raw"): """
        object_id string !
        article_key string !
        source_id string !
        publisher_id string !
        requested_url string !
        final_url string !
        canonical_url string !
        title string ?
        article_text string !
        text_checksum string !
        published_at_raw string ?
        published_at timestamp ?
        author_raw string ?
        extraction_scope string !
        keyword_hits_json json !
        triage_status string !
        triage_reason string ?
        retrieved_at timestamp !
        extractor_version string !
        triage_policy_version string !
        ingest_run_id string !
        quality_status string !
    """,
    ("bronze", "weather_raster_slice"): """
        slice_id string !
        object_id string !
        source_id string !
        source_product string !
        source_grid_version string !
        spatial_scope_id string !
        variable string !
        vertical_level string !
        source_cycle_id string !
        model_run_time timestamp ?
        valid_time timestamp !
        window_start timestamp !
        window_end timestamp !
        source_revision int !
        cell_indices list_long !
        values list_float !
        unit string !
        value_kind string !
        available_at timestamp ?
        ingest_run_id string !
        parser_version string !
        quality_status string !
    """,
    ("silver", "source_document"): """
        document_id string !
        document_version string !
        document_type string !
        source_id string !
        source_record_id string ?
        article_key string ?
        object_id string !
        source_revision string !
        title string ?
        content_text string !
        content_text_checksum string !
        source_fields_json json ?
        source_url string ?
        published_at timestamp ?
        retrieved_at timestamp !
        is_current boolean !
        normalization_version string !
        quality_status string !
    """,
    ("silver", "flood_event_mention"): """
        mention_id string !
        document_id string !
        document_version string !
        source_record_id string ?
        evidence_start long !
        evidence_end long !
        evidence_text_hash string !
        evidence_text string !
        event_type string !
        observed boolean !
        start_time timestamp ?
        end_time timestamp ?
        time_precision string !
        time_text string ?
        place_text string ?
        admin_id string ?
        admin_snapshot_id long ?
        geometry_wkb binary ?
        geometry_kind string ?
        crs string ?
        footprint_verified boolean !
        severity string ?
        casualties long ?
        affected_population long ?
        damage_value double ?
        damage_unit string ?
        raw_facts_json json !
        extractor_name string !
        extractor_version string !
        gazetteer_version string !
        confidence double !
        review_status string !
        quality_status string !
        quality_rule_ids list_string !
    """,
    ("silver", "observed_flood_event"): """
        flood_event_id string !
        event_revision int !
        canonical_payload_hash string !
        event_type string !
        start_time timestamp ?
        end_time timestamp ?
        time_precision string !
        admin_id string ?
        geometry_wkb binary ?
        geometry_kind string ?
        crs string ?
        footprint_verified boolean !
        severity string ?
        casualties long ?
        affected_population long ?
        damage_value double ?
        damage_unit string ?
        fact_resolution_json json !
        review_status string !
        is_current boolean !
        match_policy_version string !
        merge_policy_version string !
        quality_status string !
    """,
    ("silver", "event_evidence"): """
        flood_event_id string !
        event_revision int !
        mention_id string !
        evidence_role string !
        match_confidence double !
        match_policy_version string !
        quality_status string !
    """,
    ("silver", "event_basin"): """
        flood_event_id string !
        event_revision int !
        basin_id string !
        basin_version string !
        relation_type string !
        method string !
        method_version string !
        confidence double !
        affected_area_km2 double ?
        footprint_verified boolean !
        quality_status string !
    """,
    ("silver", "dim_basin"): """
        basin_id string !
        basin_version string !
        hydrobasins_level int !
        geometry_wkb binary !
        bbox_wgs84 bbox !
        crs string !
        geometry_hash string !
        next_down_id string ?
        main_basin_id string ?
        pfaf_id string ?
        topology_sort_hint long ?
        hydro_order int ?
        is_coastal boolean ?
        is_endorheic boolean ?
        basin_area_km2 double !
        upstream_area_km2 double !
        distance_to_main_sink_km double ?
        next_sink_id string ?
        distance_to_sink_km double ?
        valid_from timestamp !
        valid_to timestamp ?
        hydrobasins_object_id string !
        basinatlas_object_id string !
        quality_status string !
    """,
    ("silver", "basin_edge"): """
        basin_edge_id string !
        topology_version string !
        basin_version string !
        upstream_basin_id string !
        downstream_basin_id string ?
        source_downstream_id string ?
        edge_status string !
        topological_rank_upstream_first long !
        terminal_type string !
        cycle_check string !
        outlet_check string !
        quality_status string !
        source_object_id string !
    """,
    ("silver", "dim_river_reach"): """
        river_reach_id string !
        river_version string !
        geometry_wkb binary !
        crs string !
        hydrorivers_id string ?
        osm_way_id string ?
        river_name string ?
        stream_order int ?
        length_km double !
        upstream_node_id string ?
        downstream_node_id string ?
        source_object_id string !
    """,
    ("silver", "river_reach_edge"): """
        river_version string !
        upstream_reach_id string !
        downstream_reach_id string ?
        topology_version string !
        length_km double ?
        elevation_drop_m double ?
        channel_slope_m_m double ?
        quality_status string !
        dem_path_length_m double ?
        hydraulic_method string ?
        hydraulic_quality_status string ?
        hydraulic_reason_code string ?
        hydrology_artifact_id string ?
    """,
    ("silver", "river_basin"): """
        river_reach_id string !
        river_version string !
        basin_id string !
        basin_version string !
        geometry_processing_version string !
        length_inside_km double !
        intersection_ratio double !
        spatial_relation string !
        quality_status string !
    """,
    ("silver", "dim_road_node"): """
        road_node_id string !
        road_version string !
        osm_node_id long ?
        geometry_wkb binary !
        crs string !
        elevation_m double ?
        node_type string !
        source_object_id string !
    """,
    ("silver", "dim_road_edge"): """
        road_edge_id string !
        road_version string !
        from_node_id string !
        to_node_id string !
        osm_way_id long ?
        geometry_wkb binary !
        crs string !
        length_m double !
        base_travel_time_s double ?
        oneway boolean !
        highway_class string ?
        surface string ?
        bridge boolean ?
        tunnel boolean ?
        ford boolean ?
        osm_layer string ?
        source_object_id string !
    """,
    ("silver", "road_basin"): """
        road_edge_id string !
        road_version string !
        basin_id string !
        basin_version string !
        geometry_processing_version string !
        length_inside_m double !
        intersection_ratio double !
        quality_status string !
    """,
    ("silver", "river_crossing"): """
        crossing_id string !
        road_edge_id string !
        road_version string !
        river_reach_id string ?
        river_version string !
        crossing_type string !
        geometry_wkb binary !
        crs string !
        deck_height_m double ?
        geometry_processing_version string !
        quality_status string !
        waterway_osm_id string ?
        waterway_object_id string ?
    """,
    ("meta", "derived_objects"): """
        object_id string !
        object_uri string !
        checksum string !
        size_bytes long !
        media_type string !
        basin_id string !
        basin_version string !
        feature_build_version string !
        algorithm_version string !
        role string !
        input_object_ids_json string !
        pipeline_run_id string !
    """,
    ("silver", "basin_curve_number"): """
        basin_id string !
        basin_version string !
        cn_build_version string !
        build_scope string !
        cn_i double ?
        cn_ii double ?
        cn_iii double ?
        basin_area_km2 double !
        mapped_area_km2 double !
        coverage_fraction double !
        composition_json json !
        lookup_version string !
        method_version string !
        hsg_object_id string !
        worldcover_object_ids list_string !
        pipeline_run_id string !
        quality_status string !
    """,
    ("silver", "basin_static_feature"): """
        basin_id string !
        basin_version string !
        feature_build_version string !
        elevation_mean_m double ?
        elevation_min_m double ?
        elevation_max_m double ?
        relief_m double ?
        slope_mean_deg double ?
        slope_p90_deg double ?
        outlet_lon double ?
        outlet_lat double ?
        outlet_elevation_m double ?
        longest_flow_path_m double ?
        source_elevation_m double ?
        main_channel_slope_m_m double ?
        stream_length_km double ?
        drainage_density_km_km2 double ?
        hand_mean_m double ?
        hand_p10_m double ?
        twi_mean double ?
        twi_p90 double ?
        tc_hours double ?
        kb_fast_hours double ?
        kb_central_hours double ?
        kb_slow_hours double ?
        soil_clay_pct_0_30 double ?
        soil_sand_pct_0_30 double ?
        soil_silt_pct_0_30 double ?
        bulk_density_kg_dm3_0_30 double ?
        coarse_fragments_pct_0_30 double ?
        soil_organic_carbon_gkg_0_30 double ?
        field_capacity_m3m3_0_30 double ?
        wilting_point_m3m3_0_30 double ?
        awc_m3m3_0_30 double ?
        soil_uncertainty_ratio double ?
        forest_pct double ?
        cropland_pct double ?
        artificial_surface_pct double ?
        wetland_pct double ?
        lake_area_pct double ?
        degree_of_regulation_pct double ?
        upstream_reservoir_volume double ?
        longterm_inundation_pct double ?
        groundwater_depth_cm double ?
        atlas_elevation_mean_m double ?
        atlas_elevation_min_m double ?
        atlas_elevation_max_m double ?
        atlas_terrain_slope double ?
        atlas_stream_gradient double ?
        atlas_mean_annual_runoff_mm double ?
        atlas_discharge_mean double ?
        atlas_discharge_max double ?
        pipeline_run_id string !
        quality_status string !
    """,
    ("silver", "dim_facility"): """
        facility_id string !
        facility_version string !
        facility_type string !
        name string ?
        geometry_wkb binary !
        crs string !
        capacity int ?
        criticality_level int ?
        source_object_id string !
        valid_from timestamp !
        valid_to timestamp ?
        is_current boolean !
    """,
    ("silver", "facility_basin"): """
        facility_id string !
        facility_version string !
        basin_id string !
        basin_version string !
        geometry_processing_version string !
        spatial_relation string !
        distance_to_stream_m double ?
        distance_to_outlet_m double ?
        quality_status string !
    """,
    ("silver", "basin_feature_lineage"): """
        basin_id string !
        basin_version string !
        feature_build_version string !
        object_id string !
        role string !
        contribution string ?
        qa_status string !
    """,
    ("silver", "population_grid"): """
        source_id string !
        source_grid_version string !
        source_grid_id string !
        population_version string !
        reference_year int !
        population_count double ?
        population_density double ?
        children_population double ?
        elderly_population double ?
        population_unit string !
        available_at timestamp !
        source_object_id string !
        source_checksum string !
        quality_status string !
    """,
    ("silver", "population_by_admin"): """
        boundary_set string !
        boundary_version string !
        admin_level string !
        admin_id string !
        admin_name string !
        parent_admin_id string ?
    """ + _POPULATION_ROLLUP_FIELDS.lstrip("\n"),
    ("silver", "population_by_basin"): """
        basin_id string !
        basin_version string !
    """ + _POPULATION_ROLLUP_FIELDS.lstrip("\n"),
    ("silver", "source_grid"): """
        source_id string !
        source_grid_version string !
        source_grid_id string !
        cell_index long !
        row_index int !
        column_index int !
        geometry_wkb binary !
        bbox_wgs84 bbox !
        centroid_lon double !
        centroid_lat double !
        resolution_x double !
        resolution_y double !
        crs string !
        scope_ids list_string !
    """,
    ("silver", "grid_basin_weight"): """
        source_id string !
        source_grid_version string !
        source_grid_id string !
        basin_id string !
        basin_version string !
        geometry_processing_version string !
        intersection_area_m2 double !
        weight_by_basin double !
        weight_by_grid double !
        quality_status string !
    """,
    ("silver", "basin_weather_value"): """
        business_key_hash string !
        basin_id string !
        basin_version string !
        source_id string !
        source_product string !
        source_grid_version string !
        source_slice_id string !
        source_cycle_id string !
        model_run_time timestamp ?
        valid_time timestamp !
        window_start timestamp !
        window_end timestamp !
        variable string !
        vertical_level string !
        value double ?
        unit string !
        value_kind string !
        source_revision int !
        available_at timestamp !
        valid_coverage_fraction double !
        quality_flags_json json !
    """,
}


# Separate tables preserve the resolution and the original 1-minute contract.
_DEFINITIONS["bronze", "openweather_15min_forecast"] = (
    _DEFINITIONS["bronze", "openweather_minutely_forecast"]
    .replace("rain_raw double !", "rain_raw double ?")
    .replace("rain_rate_mm_h double !", "rain_rate_mm_h double ?")
    + "        pop double ?\n"
)
_DEFINITIONS["silver", "basin_15min_forecast"] = _DEFINITIONS[
    "silver", "basin_minutely_forecast"
]

_DEFINITIONS["bronze", "tomorrow_1min_forecast"] = (
    _DEFINITIONS["bronze", "openweather_15min_forecast"]
    .replace("pop double ?", "precipitation_probability_pct double ?")
    + "        rainfall_mm double ?\n"
)
_DEFINITIONS["silver", "basin_1min_forecast"] = _DEFINITIONS[
    "silver", "basin_minutely_forecast"
]


def table_schema(identifier: tuple[str, str]) -> pa.Schema:
    """Return a frozen physical schema; reject tables outside the contract."""
    if identifier in _DEFINITIONS:
        return _schema(_DEFINITIONS[identifier])
    if identifier == ("meta", "source_objects") or (
        len(identifier) == 2 and identifier[1] == "source_objects" and identifier[0].startswith("smoke_")
    ):
        return source_objects_arrow_schema()
    if len(identifier) == 2 and identifier[0].startswith("smoke_"):
        for (_, name), definition in _DEFINITIONS.items():
            if identifier[1] == name:
                return _schema(definition)
    raise KeyError(f"table identifier outside contract: {identifier}")
