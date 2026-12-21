"""Discover new Silver events with complete, compatible, already published Gold hours."""

from collections import defaultdict
from datetime import timedelta

from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.expressions import And, EqualTo

from flashflood_data.pipelines.gold_flood_replay.models import MAX_SLOTS, ReplayRequest
from flashflood_data.pipelines.gold_flood_replay.runtime import _CONTEXT, _EVENT, _references
from flashflood_data.pipelines.silver_road_access_points.reader import (
    NoAuditedBuildError,
    latest_audited_build,
)
from flashflood_data.shared.gold_impact_tables import RELEASE
from flashflood_data.shared.gold_replay_tables import RUN

HOUR = timedelta(hours=1)


def replay_window(event):
    start, end = event["start_time"], event["end_time"]
    if start is None or end is None or start >= end:
        return None
    first = start.replace(minute=0, second=0, microsecond=0)
    last = end.replace(minute=0, second=0, microsecond=0)
    if last < end:
        last += HOUR
    return (first, last) if last - first <= MAX_SLOTS * HOUR else None


def select_candidates(events, published):
    return [
        e
        for e in events
        if e["is_current"]
        and e["review_status"] == "accepted"
        and e["quality_status"] in ("passed", "warning")
        and e["time_precision"] in ("day", "range", "exact")
        and (e["flood_event_id"], e["event_revision"]) not in published
        and replay_window(e)
    ]


def discover(runtime):
    catalog = runtime.catalog
    event_table = ".".join(_EVENT)
    names = {event_table, "silver.event_evidence", "silver.event_basin"}
    try:
        _, _, pins = latest_audited_build(
            catalog, "silver_flood_events", {(name, "output") for name in names}
        )
    except (NoAuditedBuildError, NoSuchTableError):
        print("Waiting for the first complete Silver flood publication")
        return []
    records = (
        catalog.load_table(_EVENT)
        .scan(
            snapshot_id=pins[event_table, "output"].snapshot_id,
            row_filter=EqualTo("is_current", True),
            selected_fields=(
                "is_current",
                "flood_event_id",
                "event_revision",
                "review_status",
                "quality_status",
                "start_time",
                "end_time",
                "time_precision",
            ),
        )
        .to_arrow()
        .to_pylist()
    )
    try:
        published = {
            (row["flood_event_id"], row["event_revision"])
            for row in catalog.load_table(RUN)
            .scan(
                row_filter=EqualTo("status", "READY"),
                selected_fields=("flood_event_id", "event_revision"),
            )
            .to_arrow()
            .to_pylist()
        }
    except NoSuchTableError:
        published = set()
    remaining = select_candidates(records, published)
    if not remaining:
        return []
    by_hour = defaultdict(list)
    try:
        releases = (
            catalog.load_table(RELEASE)
            .scan(
                row_filter=And(
                    EqualTo("run_mode", "retrospective"),
                    EqualTo("product_view", "CURRENT"),
                    EqualTo("status", "PUBLISHED"),
                )
            )
            .to_arrow()
            .to_pylist()
        )
    except NoSuchTableError:
        return []
    for row in releases:
        if len(row["target_times"]) == 1:
            by_hour[row["target_times"][0]].append(row)
    plans = []
    for event in remaining:
        first, last = replay_window(event)
        targets = [first + i * HOUR for i in range((last - first) // HOUR)]
        groups = defaultdict(dict)
        for hour in targets:
            for row in sorted(
                by_hour[hour],
                key=lambda r: (r["generation"], r["published_at"], r["release_id"]),
                reverse=True,
            ):
                refs = dict(_references(row))
                if not names.issubset(refs):
                    continue
                key = tuple(row[f] for f in _CONTEXT) + tuple(refs[t] for t in sorted(names))
                groups[key].setdefault(hour, row)
        for rows in groups.values():
            if len(rows) != len(targets):
                continue
            request = ReplayRequest(
                flood_event_id=event["flood_event_id"],
                event_revision=event["event_revision"],
                timeline_start=first,
                timeline_end=last,
                warmup_start=first - 168 * HOUR,
                release_ids=tuple(row["release_id"] for row in rows.values()),
            )
            try:
                for hour, row in rows.items():
                    runtime._assessment_context(row, hour, _references(row), require_complete=True)
                runtime.plan(request)
            except (ValueError, NoSuchTableError) as exc:
                print(f"Waiting for compatible Gold releases: {event['flood_event_id']} {exc}")
                continue
            plans.append(request.model_dump(mode="json"))
            break
        else:
            print(
                f"Pending replay {event['flood_event_id']} rev={event['event_revision']} hours={len(targets)}"
            )
    return plans
