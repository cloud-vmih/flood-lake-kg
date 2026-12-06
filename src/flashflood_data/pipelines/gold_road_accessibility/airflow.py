"""Compute affected road access from versioned weather or road-status updates."""

from datetime import UTC, datetime

from airflow.sdk import Asset, dag, get_current_context, task

from flashflood_data.pipelines.gold_road_accessibility.runtime import (
    JOB,
    ScenarioRequest,
    build_road_scenario_runtime,
)

_ROAD_STATUS = Asset(name="road_status_updated", uri="iceberg://flood_lakehouse/silver/road_status_updated")
_ASSESSMENT = Asset(name="flood_assessment_updated", uri="iceberg://flood_lakehouse/gold/flood_assessment_updated")
_ROAD_ACCESS = Asset(name="road_accessibility_updated", uri="iceberg://flood_lakehouse/gold/road_accessibility_updated")


@task(retries=1)
def plan_gold_accessibility():
    context = get_current_context()
    config = dict(context["dag_run"].conf or {})
    events = context.get("triggering_asset_events") or {}
    changes = sorted(
        (event for source_events in events.values() for event in source_events),
        key=lambda event: event.timestamp,
        reverse=True,
    )
    if changes:
        extra = changes[0].extra or {}
        config.setdefault("mode", "live")
        config.setdefault("as_of", changes[0].timestamp.isoformat())
        if "match_version" in extra:
            config.setdefault("road_version", extra["road_version"])
            config["status_match_version"] = extra["match_version"]
            config["status_snapshot_id"] = extra["snapshot_id"]
            config["status_pipeline_run_id"] = extra["pipeline_run_id"]
        if "assessment_set_id" in extra:
            config.setdefault("assessment_set_id", extra["assessment_set_id"])
            if "target_time" in extra:
                config.setdefault("target", extra["target_time"])
    else:
        config.setdefault("as_of", context["dag_run"].logical_date or context["dag_run"].run_after)
    return build_road_scenario_runtime().plan(ScenarioRequest.model_validate(config))


@task(retries=2, pool="silver_writer", outlets=[_ROAD_ACCESS])
def publish_gold_accessibility(plan):
    context = get_current_context()
    result = build_road_scenario_runtime().execute(plan, orchestrator_run_id=context["run_id"])
    context["outlet_events"][_ROAD_ACCESS].extra = result
    return result


@dag(
    dag_id=JOB,
    schedule=_ROAD_STATUS | _ASSESSMENT,
    catchup=False,
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    max_active_runs=1,
    is_paused_upon_creation=True,
    tags=["gold", "roads", "accessibility"],
)
def road_accessibility_dag():
    publish_gold_accessibility(plan_gold_accessibility())


gold_road_accessibility = road_accessibility_dag()
