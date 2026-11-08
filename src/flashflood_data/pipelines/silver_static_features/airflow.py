"""Manual Airflow orchestration for basin static features."""

from datetime import UTC, datetime

from airflow.sdk import dag, get_current_context, task


@task(retries=1)
def plan_static_build() -> str:
    from flashflood_data.pipelines.silver_static_features.runtime import plan_static_build as plan

    context = get_current_context()
    return plan(context["run_id"], context["dag_run"].conf.get("basin_ids"))


@task(retries=1, pool="silver_writer")
def execute_static_build(plan_uri: str) -> dict:
    from flashflood_data.pipelines.silver_static_features.runtime import (
        execute_static_build as execute,
    )

    result = execute(plan_uri)
    # Keep per-basin version maps in the durable plan, rather than growing XCom
    # with the number of basins in the AOI.
    publications = result.pop("reused_publications", {})
    result["reused_publication_count"] = len(publications)
    result["plan_uri"] = plan_uri
    return result


@dag(
    dag_id="silver_basin_static_features",
    description="Publish versioned basin static feature groups with Spark and Meta audit",
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    tags=["silver", "static", "spark", "iceberg"],
)
def basin_static_features_dag():
    execute_static_build(plan_static_build())


silver_basin_static_features = basin_static_features_dag()
