"""Iceberg contracts for immutable historical replay timelines."""

RUN = ("gold", "flood_replay_run")
SLOT = ("gold", "flood_replay_slot")

GOLD_REPLAY_SCHEMAS = {
    RUN: """
        replay_run_id string !
        flood_event_id string !
        event_revision int !
        replay_kind string !
        spatial_scope_id string !
        configuration_id string !
        timeline_start timestamp !
        timeline_end timestamp !
        warmup_start timestamp !
        slot_step_minutes int !
        slot_snapshot_id long !
        input_snapshot_refs json !
        exposure_context json !
        impact_policy_id string !
        routing_policy_id string !
        pipeline_run_id string !
        status string !
        published_at timestamp !
    """,
    SLOT: """
        replay_run_id string !
        slot_index int !
        slot_time timestamp !
        assessment_set_refs json !
        release_refs json !
        data_status string !
        coverage_summary json !
        reason_codes list_string !
    """,
}
