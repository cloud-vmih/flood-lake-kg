"""Manual DAG for retrospective Gold flood assessment."""

from datetime import UTC, datetime

from airflow.sdk import dag, get_current_context, task

from flashflood_data.pipelines.gold_basin_flood_assessment.models import JOB, AssessmentRequest
from flashflood_data.pipelines.gold_basin_flood_assessment.runtime import (
    STAGE_COMPUTE,
    STAGE_WEATHER,
    build_runtime,
)


@task(retries=1)
def plan_assessment() -> dict:
    run = get_current_context()["dag_run"]
    return build_runtime().plan(AssessmentRequest.model_validate(run.conf or {}))


@task(retries=1, pool="silver_writer", retry_exponential_backoff=True)
def stage_weather_windows(plan: dict) -> dict:
    return build_runtime().stage(plan, STAGE_WEATHER)


@task(retries=1, pool="silver_writer", retry_exponential_backoff=True)
def compute_assessment(plan: dict, weather: dict) -> dict:
    return build_runtime().stage(plan, STAGE_COMPUTE, previous=weather)


@task(retries=2, pool="gold_writer", retry_exponential_backoff=True)
def publish_assessment(plan: dict, weather: dict, computed: dict) -> dict:
    return build_runtime().publish(
        plan,
        weather,
        computed,
        orchestrator_run_id=get_current_context()["run_id"],
    )


@dag(
    dag_id=JOB,
    description="Compute SCS-CN excess rainfall and historical runoff for 3-hour basin windows",
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    tags=["gold", "assessment", "retrospective", "spark", "iceberg"],
)
def basin_flood_assessment_dag():
    plan = plan_assessment()
    weather = stage_weather_windows(plan)
    computed = compute_assessment(plan, weather)
    publish_assessment(plan, weather, computed)


gold_basin_flood_assessment = basin_flood_assessment_dag()
