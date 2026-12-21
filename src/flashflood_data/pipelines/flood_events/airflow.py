"""Two manual DAGs; Airflow transports only small plans/results, never data rows."""

from datetime import UTC, datetime

from airflow.exceptions import AirflowException
from airflow.sdk import dag, task

from flashflood_data.pipelines.flood_events.runtime import build_flood_silver_runtime


@task(retries=1, retry_exponential_backoff=True)
def pin_input_snapshots(pipeline, mentions_plan=None):
    from airflow.sdk import get_current_context

    run = get_current_context()["dag_run"]
    batch = mentions_plan.get("review_batch") if mentions_plan else None
    if pipeline == "flood_event_mentions" and run.dag_id == "flood_news_collection":
        batch = (run.conf or {}).get("review_batch")
    return build_flood_silver_runtime().plan(pipeline, batch=batch)


@task(retries=1, retry_exponential_backoff=True, pool="silver_writer")
def submit_flood_application(plan, orchestrator_run_id):
    result = build_flood_silver_runtime().execute(plan, orchestrator_run_id=orchestrator_run_id)
    if result.get("status") not in {"succeeded", "skipped"}:
        raise AirflowException("Flood Spark application did not succeed")
    return result


def make_flood_dag(pipeline):
    @dag(
        dag_id=pipeline,
        # Each manual DAG is exported by its own file. Other DAGs reuse the tasks above.
        auto_register=False,
        schedule=None,
        start_date=datetime(2026, 1, 1, tzinfo=UTC),
        catchup=False,
        max_active_runs=1,
        is_paused_upon_creation=True,
        tags=["silver", "flood", "spark", "iceberg"],
    )
    def workflow():
        plan = pin_input_snapshots(pipeline)
        submit_flood_application(plan, "{{ run_id }}")

    return workflow()


flood_event_mentions = make_flood_dag("flood_event_mentions")
silver_flood_events = make_flood_dag("silver_flood_events")
