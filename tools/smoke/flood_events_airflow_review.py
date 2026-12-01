"""Parse the two Flood DAGs without connecting to an Airflow database."""

from flashflood_data.pipelines.flood_events.airflow import flood_event_mentions, silver_flood_events
from flashflood_data.pipelines.flood_events.historical_airflow import historical_flood_to_bronze

for workflow in (flood_event_mentions, silver_flood_events):
    assert workflow.schedule is None
    assert workflow.max_active_runs == 1
    assert set(workflow.task_ids) == {"pin_input_snapshots", "submit_flood_application"}
    submit = workflow.get_task("submit_flood_application")
    assert submit.pool == "silver_writer"
    assert submit.upstream_task_ids == {"pin_input_snapshots"}
    print("PASS:", workflow.dag_id, "manual; single active run; submit uses shared writer pool")

historical = historical_flood_to_bronze
assert historical.schedule is None and historical.max_active_runs == 1
assert set(historical.task_ids) == {"land_historical_workbook", "parse_historical_object"}
assert historical.get_task("land_historical_workbook").pool == "source_landing_writer"
assert historical.get_task("parse_historical_object").pool == "bronze_writer"
assert historical.get_task("parse_historical_object").upstream_task_ids == {
    "land_historical_workbook"
}
print("PASS:", historical.dag_id, "manual; Raw → Bronze; existing writer pools")
