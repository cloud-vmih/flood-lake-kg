"""Manual Crossing DAG with independently retryable Spark stages."""

from datetime import UTC, datetime

from airflow.sdk import dag, get_current_context, task
from airflow.sdk.exceptions import AirflowSkipException

from flashflood_data.pipelines.silver_crossings.pipeline import CrossingsBuildPlan
from flashflood_data.pipelines.silver_crossings.runtime import build_crossings_runtime

_SPARK_TASK = {"retries": 1, "retry_exponential_backoff": True, "pool": "silver_writer"}


@task(retries=1)
def plan_river_crossings():
    runtime = build_crossings_runtime()
    plan = runtime.plan()
    if runtime.completed(plan):
        raise AirflowSkipException(f"Crossing build already audited: {plan.pipeline_run_id}")
    return plan.to_document()


@task(**_SPARK_TASK)
def detect_crossing_candidates(plan):
    return build_crossings_runtime().execute(CrossingsBuildPlan.from_document(plan), "detect")


@task(**_SPARK_TASK)
def validate_crossings(plan, detected):
    return build_crossings_runtime().execute(
        CrossingsBuildPlan.from_document(plan), "validate", (detected,)
    )


@task(**_SPARK_TASK)
def publish_crossings(plan, validated):
    return build_crossings_runtime().execute(
        CrossingsBuildPlan.from_document(plan),
        "publish",
        (validated,),
        orchestrator_run_id=get_current_context()["run_id"],
    )


@dag(
    dag_id="silver_river_crossings",
    description="Detect road–river crossings in the audited Road basin area",
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    tags=["silver", "crossing", "spark", "sedona", "iceberg"],
)
def crossings_dag():
    plan = plan_river_crossings()
    detected = detect_crossing_candidates(plan)
    validated = validate_crossings(plan, detected)
    publish_crossings(plan, validated)


silver_river_crossings = crossings_dag()
