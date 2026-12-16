"""Bounded manifest and Parquet maintenance for the local weather lakehouse."""

import json
import logging
from datetime import UTC, datetime, timedelta

from airflow.sdk import dag, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException

from flashflood_data.core.lakehouse import LakehouseSettings
from flashflood_data.pipelines.weather_maintenance import runtime
from flashflood_data.pipelines.weather_maintenance.planning import PIPELINE

_LOG = logging.getLogger(__name__)


@task(execution_timeout=timedelta(minutes=5), retries=0)
def inspect_tables() -> dict:
    dag_run = get_current_context()["dag_run"]
    return runtime.inspect(LakehouseSettings(), dag_run.run_id, dag_run.conf or {},
                           scheduled=str(dag_run.run_type) == "scheduled")


@task.branch
def select_candidate(inspection: dict) -> str:
    candidate = inspection["candidate"]
    if candidate is None:
        return "verify_and_record"
    if candidate["table"].startswith("bronze."):
        return "compact_bronze"
    return "compact_meta"


@task(retries=0, execution_timeout=timedelta(minutes=6), priority_weight=1, weight_rule="absolute")
def compact_table(inspection: dict) -> dict:
    report = runtime.apply(LakehouseSettings(), inspection["candidate"])
    _LOG.info("weather_maintenance_receipt %s", json.dumps(report, sort_keys=True))
    if report["status"] == "failed":
        raise AirflowFailException(report["reason"])
    return report


@task(trigger_rule="none_failed_min_one_success")
def verify_and_record(inspection: dict) -> None:
    report = inspection["summary"]
    counts: dict[str, int] = {}
    for row in report["observations"]:
        reason = row["reason"]
        counts[reason] = counts.get(reason, 0) + 1
    _LOG.info("weather_maintenance run=%s mode=%s outcomes=%s", report["run_key"], report["mode"], counts)


@dag(dag_id=PIPELINE, schedule="35 * * * *", start_date=datetime(2026, 12, 16, tzinfo=UTC),
     catchup=False, max_active_runs=1, is_paused_upon_creation=True, tags=["weather", "maintenance", "iceberg"])
def maintenance():
    inspection = inspect_tables()
    route = select_candidate(inspection)
    meta = compact_table.override(task_id="compact_meta", pool="weather_maintenance")(inspection)
    bronze = compact_table.override(task_id="compact_bronze", pool="weather_bronze_writer")(inspection)
    summary = verify_and_record(inspection)
    route >> [meta, bronze, summary]
    [meta, bronze] >> summary


iceberg_weather_maintenance = maintenance()
