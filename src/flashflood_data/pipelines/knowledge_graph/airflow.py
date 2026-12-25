"""Synchronize Neo4j from audited Silver snapshots and publish READY graph versions."""

from datetime import UTC, datetime

from airflow.sdk import Asset, dag, get_current_context, task
from airflow.sdk.exceptions import AirflowSkipException

from flashflood_data.pipelines.knowledge_graph import JOB

GRAPH_UPDATED = Asset(name="kg_graph_updated", uri="neo4j://flood_lakehouse/kg/graph_updated")


@task(retries=2)
def plan_graph_version():
    from flashflood_data.pipelines.knowledge_graph.runtime import graph_runtime

    with graph_runtime() as runtime:
        plan = runtime.plan()
        runtime.repository.ensure_schema()
        if get_current_context()["dag_run"].run_type != "manual" and runtime.repository.get(
            plan["graph_version"], ready=True,
        ):
            raise AirflowSkipException("The audited Silver snapshots already have a READY graph version")
        return plan


@task(retries=2)
def write_projection(plan):
    from flashflood_data.pipelines.knowledge_graph.runtime import graph_runtime

    with graph_runtime() as runtime:
        runtime.stage(plan, get_current_context()["run_id"])
    return plan


@task(retries=2)
def validate_graph(plan):
    from flashflood_data.pipelines.knowledge_graph.runtime import graph_runtime

    with graph_runtime() as runtime:
        coverage = runtime.validate(plan, get_current_context()["run_id"])
    return {"plan": plan, "coverage": coverage}


@task(retries=2, outlets=[GRAPH_UPDATED])
def publish_graph(staged):
    from flashflood_data.pipelines.knowledge_graph.runtime import graph_runtime

    context = get_current_context()
    with graph_runtime() as runtime:
        result = runtime.publish(staged["plan"], staged["coverage"], context["run_id"])
    context["outlet_events"][GRAPH_UPDATED].extra = result
    return result


@dag(
    dag_id=JOB, schedule="*/15 * * * *", start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False, max_active_runs=1, is_paused_upon_creation=True,
    tags=["kg", "neo4j", "silver"],
)
def graph_sync_dag():
    publish_graph(validate_graph(write_projection(plan_graph_version())))


kg_graph_sync = graph_sync_dag()
