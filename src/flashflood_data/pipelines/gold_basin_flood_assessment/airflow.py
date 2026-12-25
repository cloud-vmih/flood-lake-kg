"""Run manual assessments and opt-in operational Gold updates."""

from datetime import UTC, datetime

from airflow.exceptions import AirflowSkipException
from airflow.sdk import Asset, dag, get_current_context, task
from airflow.timetables.assets import AssetOrTimeSchedule
from airflow.timetables.trigger import CronTriggerTimetable

from flashflood_data.core.paths import ProjectPaths
from flashflood_data.pipelines.gold_basin_flood_assessment.config import CONFIG_PATH, load_config
from flashflood_data.pipelines.gold_basin_flood_assessment.models import JOB, AssessmentRequest

_SILVER_UPDATE = Asset(
    name="weather_incremental_updated",
    uri="iceberg://flood_lakehouse/silver/weather_incremental_updated",
)
_ASSESSMENT_PUBLISHED = Asset(
    name="flood_assessment_published",
    uri="iceberg://flood_lakehouse/gold/flood_assessment_published",
)


def build_runtime():
    """Load the Iceberg dependencies only inside the task process."""
    from flashflood_data.pipelines.gold_basin_flood_assessment import runtime

    return runtime.build_runtime()


def assessment_schedule(*, enabled):
    if enabled:
        return AssetOrTimeSchedule(
            timetable=CronTriggerTimetable("*/30 * * * *", timezone="UTC"),
            assets=_SILVER_UPDATE,
        )
    return None


@task(retries=1)
def plan_assessment() -> list[dict]:
    context = get_current_context()
    run = context["dag_run"]
    runtime = build_runtime()
    if run.run_type == "manual":
        return [runtime.plan(AssessmentRequest.model_validate(run.conf or {}))]
    events = [
        event for source_events in (context.get("triggering_asset_events") or {}).values()
        for event in source_events
    ]
    plans = runtime.plan_live(
        max(event.timestamp for event in events) if events else run.run_after,
        [event.extra or {} for event in events] if events else None,
    )
    if not plans:
        raise AirflowSkipException("No changed eligible inputs for Gold live targets")
    return plans


@task(retries=1, pool="silver_writer", retry_exponential_backoff=True)
def stage_weather_windows(plan: list[dict]) -> list[dict]:
    from flashflood_data.pipelines.gold_basin_flood_assessment.runtime import STAGE_WEATHER

    runtime = build_runtime()
    return [runtime.stage(item, STAGE_WEATHER) for item in plan]


@task(retries=1, pool="silver_writer", retry_exponential_backoff=True)
def compute_assessment(plan: list[dict], weather: list[dict]) -> list[dict]:
    from flashflood_data.pipelines.gold_basin_flood_assessment.runtime import STAGE_COMPUTE

    runtime = build_runtime()
    return [
        runtime.stage(item, STAGE_COMPUTE, previous=receipt)
        for item, receipt in zip(plan, weather, strict=True)
    ]


@task(retries=2, pool="gold_writer", retry_exponential_backoff=True, outlets=[_ASSESSMENT_PUBLISHED])
def publish_assessment(plan: list[dict], weather: list[dict], computed: list[dict]) -> dict:
    runtime = build_runtime()
    context = get_current_context()
    published = runtime.publish_many(
        zip(plan, weather, computed, strict=True), orchestrator_run_id=context["run_id"],
    )
    sets = published["sets"]
    if not sets:
        raise AirflowSkipException("No audited Gold assessment sets")
    # A retry can recover asset delivery from the same audited snapshot and set IDs.
    context["outlet_events"][_ASSESSMENT_PUBLISHED].extra = {"sets": sets}
    return published


@dag(
    dag_id=JOB,
    description="Compute rainfall, SCS-CN excess and available runoff for 1-, 3- and 6-hour windows",
    schedule=assessment_schedule(
        enabled=load_config(ProjectPaths.discover().root / CONFIG_PATH).enable_operational_schedule,
    ),
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    tags=["gold", "assessment", "spark", "iceberg"],
)
def basin_flood_assessment_dag():
    plan = plan_assessment()
    weather = stage_weather_windows(plan)
    computed = compute_assessment(plan, weather)
    publish_assessment(plan, weather, computed)


gold_basin_flood_assessment = basin_flood_assessment_dag()
