"""Airflow tasks for independent terrain and travel profile publications."""

from datetime import UTC, datetime

from airflow.sdk import dag, get_current_context, task

from flashflood_data.pipelines.silver_road_routing_profile.runtime import build_runtime


@task(retries=1, retry_exponential_backoff=True)
def plan_routing_profile():
    dag_run = get_current_context().get("dag_run")
    config = (dag_run.conf or {}) if dag_run else {}
    return build_runtime().plan(road_version=config.get("road_version"))


@task(retries=1, retry_exponential_backoff=True, pool="silver_writer")
def build_edge_terrain(plan):
    return build_runtime().execute(
        plan, "terrain", orchestrator_run_id=get_current_context()["run_id"]
    )


@task(retries=1, retry_exponential_backoff=True, pool="silver_writer")
def build_travel_profile(plan, terrain_snapshot_id):
    return build_runtime().execute(plan, "travel", terrain_snapshot_id=terrain_snapshot_id)


@task(retries=1, retry_exponential_backoff=True, pool="silver_writer")
def publish_routing_profile(plan, terrain_snapshot_id, dataset):
    return build_runtime().execute(
        plan,
        "publish",
        terrain_snapshot_id=terrain_snapshot_id,
        dataset=dataset,
        orchestrator_run_id=get_current_context()["run_id"],
    )


@dag(
    dag_id="silver_road_routing_profile",
    description="Publish audited road terrain and directional vehicle travel costs",
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    tags=["silver", "road", "routing", "spark", "iceberg"],
)
def routing_profile_dag():
    plan = plan_routing_profile()
    terrain = build_edge_terrain(plan)
    travel = build_travel_profile(plan, terrain)
    publish_routing_profile(plan, terrain, travel)


silver_road_routing_profile = routing_profile_dag()
