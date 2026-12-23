"""Archive experimental forecasts without emitting an operational release."""

import os
from datetime import UTC, datetime

from airflow.sdk import dag, get_current_context, task
from pydantic import AwareDatetime, BaseModel, ConfigDict


class Request(BaseModel):
    model_config = ConfigDict(extra="forbid")
    as_of: AwareDatetime | None = None


@dag(
    dag_id="gold_forecast_rainfall_outlook",
    schedule="*/30 * * * *" if os.getenv("FORECAST_OUTLOOK_ARCHIVE_ENABLED", "").lower() == "true" else None,
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    tags=["gold", "forecast", "experimental"],
)
def forecast_rainfall_outlook():
    @task(pool="gold_writer", retries=1, retry_exponential_backoff=True)
    def archive():
        from flashflood_data.pipelines.forecast_outlook import run

        context = get_current_context()
        dag_run = context["dag_run"]
        now = datetime.now(UTC)
        cutoff = Request.model_validate(dag_run.conf or {}).as_of or dag_run.run_after
        if cutoff > now:
            raise ValueError("as_of cannot be in the future")
        return run(os.getenv("FORECAST_OUTLOOK_TRINO_URL", "http://trino:8080"), cutoff, context["run_id"])

    archive()


gold_forecast_rainfall_outlook = forecast_rainfall_outlook()
