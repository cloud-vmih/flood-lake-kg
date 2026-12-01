"""Manual historical Landing/Bronze DAG; XCom contains identities and results only."""

from datetime import UTC, datetime

from airflow.sdk import dag, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException

from flashflood_data.pipelines.flood_events.historical_ingest import build_historical_ingest


@task(retries=2, pool="source_landing_writer")
def land_historical_workbook():
    run_id = get_current_context()["run_id"]
    try:
        return build_historical_ingest().land(run_id=run_id)
    except ValueError as error:
        raise AirflowFailException(str(error)) from error


@task(retries=2, pool="bronze_writer")
def parse_historical_object(landed):
    run_id = get_current_context()["run_id"]
    try:
        return build_historical_ingest().bronze(landed["object_id"], run_id=run_id)
    except ValueError as error:
        raise AirflowFailException(str(error)) from error


@dag(
    dag_id="historical_flood_to_bronze",
    schedule=None,
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    tags=["source", "historical", "bronze"],
)
def workflow():
    landed = land_historical_workbook()
    parse_historical_object(landed)


historical_flood_to_bronze = workflow()
