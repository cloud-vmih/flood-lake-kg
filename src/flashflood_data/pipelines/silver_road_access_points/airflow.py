"""Manual, restartable Airflow stages for a versioned access-point build."""

from datetime import UTC, datetime

from airflow.sdk import dag, get_current_context, task

from flashflood_data.pipelines.silver_road_access_points.runtime import (
    AccessPlan,
    build_access_runtime,
)


@task(retries=1, retry_exponential_backoff=True)
def plan_access_points() -> dict:
    config = get_current_context()["dag_run"].conf or {}
    return build_access_runtime().plan(road_version=config.get("road_version")).to_document()


@task(retries=1, retry_exponential_backoff=True)
def snap_to_graph(plan: dict) -> dict:
    import pyarrow as pa

    # Keep Parquet decode and prefetch from fanning out in the LocalExecutor worker.
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    return build_access_runtime().snap(AccessPlan.from_document(plan))


@task(retries=1, retry_exponential_backoff=True, pool="silver_writer")
def publish_access_points(plan: dict, stage: dict) -> dict:
    return build_access_runtime().publish(
        AccessPlan.from_document(plan), stage, orchestrator_run_id=get_current_context()["run_id"],
    )


@dag(
    dag_id="silver_road_access_points",
    description="Snap settlement, service and gateway points to an audited road graph",
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    tags=["silver", "road", "accessibility", "iceberg"],
)
def access_points_dag():
    plan = plan_access_points()
    publish_access_points(plan, snap_to_graph(plan))


silver_road_access_points = access_points_dag()
