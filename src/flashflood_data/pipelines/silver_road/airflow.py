"""Road Network DAG with one task per restartable stage."""

from datetime import UTC, datetime

from airflow.sdk import dag, get_current_context, task


@task(retries=1, retry_exponential_backoff=True)
def plan_road_network():
    from flashflood_data.pipelines.silver_road.runtime import build_road_runtime

    return build_road_runtime().plan().to_document()


@task(retries=1, retry_exponential_backoff=True, pool="silver_writer")
def normalize_road_ways(plan):
    from flashflood_data.pipelines.silver_road.pipeline import RoadBuildPlan
    from flashflood_data.pipelines.silver_road.runtime import build_road_runtime

    return build_road_runtime().execute(RoadBuildPlan.from_document(plan), "normalize")


@task(retries=1, retry_exponential_backoff=True, pool="silver_writer")
def build_road_graph(plan, normalized):
    from flashflood_data.pipelines.silver_road.pipeline import RoadBuildPlan
    from flashflood_data.pipelines.silver_road.runtime import build_road_runtime

    return build_road_runtime().execute(RoadBuildPlan.from_document(plan), "graph", (normalized,))


@task(retries=1, retry_exponential_backoff=True, pool="silver_writer")
def publish_road_network(plan, normalized, graph):
    from flashflood_data.pipelines.silver_road.pipeline import RoadBuildPlan
    from flashflood_data.pipelines.silver_road.runtime import build_road_runtime

    return build_road_runtime().execute(
        RoadBuildPlan.from_document(plan),
        "publish",
        (normalized, graph),
        orchestrator_run_id=get_current_context()["run_id"],
    )


@dag(
    dag_id="silver_road_network",
    description="Build OSM road graph and Sơn La basin links",
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    tags=["silver", "road", "spark", "sedona", "iceberg"],
)
def road_network_dag():
    plan = plan_road_network()
    normalized = normalize_road_ways(plan)
    graph = build_road_graph(plan, normalized)
    publish_road_network(plan, normalized, graph)


silver_road_network = road_network_dag()
