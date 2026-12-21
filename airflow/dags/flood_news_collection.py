"""Collect Sơn La flood news and publish Raw, Bronze and Silver once a day."""

import subprocess
import sys
from datetime import timedelta

import pendulum
from airflow.sdk import dag, get_current_context, task
from airflow.sdk.exceptions import AirflowSkipException
from airflow.timetables.trigger import CronTriggerTimetable

from flashflood_data.pipelines.flood_events.airflow import (
    pin_input_snapshots,
    submit_flood_application,
)
from flashflood_data.pipelines.flood_events.runtime import build_flood_silver_runtime


@dag(
    dag_id="flood_news_collection",
    schedule=CronTriggerTimetable("0 7 * * *", timezone="Asia/Ho_Chi_Minh", run_immediately=False),
    start_date=pendulum.datetime(2026, 12, 17, tz="Asia/Ho_Chi_Minh"),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    tags=["flood", "news"],
)
def flood_news_collection():
    @task(retries=1, retry_delay=timedelta(minutes=10))
    def collect_rss():
        conf = get_current_context()["dag_run"].conf or {}
        if conf.get("review_only") is True or conf.get("archive_only") is True:
            return
        command = [sys.executable, "tools/news_crawl/discover_articles.py", "--refresh-limit", "4"]
        # Retry partial acquisition once before publishing the usable archive.
        if get_current_context()["ti"].try_number > 1:
            command.append("--allow-partial")
        subprocess.run(
            command,
            cwd="/opt/flashflood",
            check=True,
        )

    @task(pool="bronze_writer", retries=1, retry_delay=timedelta(minutes=5))
    def publish_news_bronze():
        from flashflood_data.pipelines.flood_events.news_batch import publish_news

        if (get_current_context()["dag_run"].conf or {}).get("review_only") is True:
            return {"review_only": True}
        runtime = build_flood_silver_runtime()
        conf = get_current_context()["dag_run"].conf or {}
        report = publish_news(
            runtime,
            runtime.root / "dataset/news_crawl/rss/acquisition.json",
            max_articles=conf.get("max_articles", 12),
        )
        if not report["available"]:
            raise AirflowSkipException("No matching news articles in archive")
        return report

    bronze = publish_news_bronze()
    collect_rss() >> bronze
    mentions_plan = pin_input_snapshots.override(task_id="pin_mentions")("flood_event_mentions")
    bronze >> mentions_plan
    mentions = submit_flood_application.override(task_id="flood_event_mentions")(
        mentions_plan, "{{ run_id }}"
    )
    events_plan = pin_input_snapshots.override(task_id="pin_events")(
        "silver_flood_events", mentions_plan
    )
    mentions >> events_plan
    submit_flood_application.override(task_id="silver_flood_events")(events_plan, "{{ run_id }}")


flood_news_collection_dag = flood_news_collection()
