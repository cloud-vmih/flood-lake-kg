"""Recover operational Gold targets from acknowledged Silver updates."""

import json
import logging

from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.expressions import And, EqualTo, GreaterThanOrEqual, In, LessThanOrEqual

from flashflood_data.pipelines.gold_basin_flood_assessment.models import (
    HOUR,
    LIVE_LOOKBACK_HOURS,
    WEATHER,
)
from flashflood_data.pipelines.silver_weather.incremental import INCREMENTAL_JOB_NAME
from flashflood_data.pipelines.weather_ingest.changes import WeatherChangeStore

_LOG = logging.getLogger(__name__)


def recent_silver_updates(catalog, object_store, as_of_time):
    """Find completed Silver changes even when an Airflow notification was lost."""
    try:
        audit = catalog.load_table(("meta", "pipeline_runs"))
    except NoSuchTableError:
        return ()
    audit_rows = audit.scan(
        row_filter=And(
            EqualTo("job_name", INCREMENTAL_JOB_NAME),
            In("status", ("succeeded", "succeeded_with_warning")),
            GreaterThanOrEqual("finished_at", as_of_time - LIVE_LOOKBACK_HOURS * HOUR),
            LessThanOrEqual("finished_at", as_of_time),
        ),
        selected_fields=("pipeline_run_id", "metrics_json"),
    ).to_arrow().to_pylist()

    snapshots_by_change = {}
    for row in audit_rows:
        try:
            metrics = json.loads(row["metrics_json"] or "{}")
            metadata = metrics.get("build_metadata", {})
            snapshot = metrics.get("output_snapshots", {}).get(WEATHER)
            if type(snapshot) is not int or snapshot <= 0:
                continue
            batch = metadata.get("bronze_change_ids", [])
            members = json.loads(batch) if isinstance(batch, str) else batch
            if not isinstance(members, list):
                raise TypeError("invalid batch of Silver weather changes")
            if change_id := metadata.get("bronze_change_id"):
                members = [*members, change_id]
            if not all(isinstance(item, str) for item in members):
                raise ValueError("invalid change ID in Silver weather audit")
            for item in members:
                snapshots_by_change.setdefault(item, set()).add(snapshot)
        except (AttributeError, TypeError, ValueError):
            _LOG.warning("Invalid Silver recovery metadata for %s", row["pipeline_run_id"])

    store = WeatherChangeStore(object_store)
    events = []
    for change_id, snapshots in sorted(snapshots_by_change.items()):
        try:
            event = store.published_event(change_id)
        except (TypeError, ValueError):
            _LOG.warning("Invalid Silver weather receipt for %s", change_id)
            continue
        if event is not None and event["silver_snapshot_id"] in snapshots:
            events.append(event)
    return tuple(events)
