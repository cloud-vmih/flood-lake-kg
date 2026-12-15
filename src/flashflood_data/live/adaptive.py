"""Turn published CURRENT risk assessments into bounded monitoring sessions."""

import json
from collections import Counter, defaultdict
from datetime import timedelta

from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.expressions import And, EqualTo, GreaterThan, In, LessThanOrEqual

from flashflood_data.live.monitoring import _insert_session, _timestamp, _transaction
from flashflood_data.pipelines.gold_impact.inputs import ASSESSMENT
from flashflood_data.pipelines.silver_road_access_points.reader import pinned_rows
from flashflood_data.shared.gold_impact_tables import RELEASE
from flashflood_data.shared.spark.models import PinnedSnapshot

POLICY_VERSION = "tomorrow-priority-v1"
SESSION_LENGTH = timedelta(minutes=30)
COOLDOWN_SECONDS = 1800

_STATE = """
CREATE TABLE IF NOT EXISTS adaptive_basin (
    scope_id TEXT NOT NULL,
    basin_id TEXT NOT NULL,
    release_id TEXT NOT NULL,
    policy_version TEXT NOT NULL,
    target_time INTEGER NOT NULL,
    generation INTEGER NOT NULL,
    lower_count INTEGER NOT NULL,
    lower_target INTEGER,
    cooldown_until INTEGER NOT NULL,
    PRIMARY KEY (scope_id, basin_id)
)
"""
_SESSIONS = """
CREATE TABLE IF NOT EXISTS adaptive_session (
    scope_id TEXT NOT NULL,
    basin_id TEXT NOT NULL,
    session_id TEXT NOT NULL PRIMARY KEY REFERENCES session(session_id)
)
"""


def reconcile_latest(catalog, ledger, points, *, scope_id, threshold_version, now):
    """Read the newest eligible manifest and its immutable assessment snapshot."""
    _timestamp(now)
    if not scope_id.strip() or not threshold_version.strip() or not points:
        raise ValueError("adaptive scope, threshold version and monitoring points are required")
    try:
        table = catalog.load_table(RELEASE)
    except NoSuchTableError:
        return {"status": "NO_RELEASE"}
    releases = table.scan(row_filter=And(
        EqualTo("scope_id", scope_id), EqualTo("run_mode", "operational"),
        EqualTo("product_view", "CURRENT"), EqualTo("status", "PUBLISHED"),
        LessThanOrEqual("published_at", now), GreaterThan("freshness_deadline", now),
    )).to_arrow().to_pylist()
    candidates = [
        (target, release) for release in releases for target in release["target_times"]
        if target <= now
    ]
    if not candidates:
        return {"status": "NO_RELEASE"}
    target, release = max(candidates, key=lambda item: (item[0], item[1]["generation"]))
    selected = [point for point in points if point.basin_version == release["basin_version"]]
    if not selected:
        return {"status": "NO_MAPPING", "release_id": release["release_id"]}
    refs = json.loads(release["input_snapshot_refs"])
    pins = {ref["iceberg_snapshot_id"] for ref in refs if ref["table_name"] == ASSESSMENT}
    if len(pins) != 1:
        raise ValueError("published release must pin one assessment snapshot")
    assessments = pinned_rows(
        catalog, PinnedSnapshot(ASSESSMENT, pins.pop()),
        row_filter=And(
            In("assessment_set_id", release["assessment_set_ids"]),
            In("basin_id", {point.basin_id for point in selected}),
            EqualTo("target_time", target), EqualTo("assessment_type", "CURRENT"),
            EqualTo("window_hours", 3), EqualTo("run_mode", "operational"),
            EqualTo("spatial_scope_id", scope_id),
            EqualTo("basin_version", release["basin_version"]),
            LessThanOrEqual("as_of_time", release["as_of_time"]),
        ),
        selected_fields=("basin_id", "threshold_version", "data_status", "priority_level"),
    ).to_arrow().to_pylist()
    by_basin = {row["basin_id"]: row for row in assessments}
    if len(by_basin) != len(assessments):
        raise ValueError("published release has multiple assessments for a basin and target")
    return apply_release(
        ledger, release, target, selected, by_basin, threshold_version=threshold_version, now=now,
    )


def apply_release(ledger, release, target, points, assessments, *, threshold_version, now):
    """Apply decisions and session changes together so retries cannot open duplicates."""
    grouped = defaultdict(dict)
    sampling = {}
    for point in points:
        group = grouped[point.basin_id]
        if (sampling.setdefault(point.basin_id, point.sampling_version) != point.sampling_version
                or point.location_id in group):
            raise ValueError("adaptive mapping must use one sampling version per basin")
        group[point.location_id] = point
    current = _timestamp(now)
    expires = _timestamp(min(release["freshness_deadline"], now + SESSION_LENGTH))
    if expires <= current:
        return {"status": "STALE"}
    rank = _timestamp(target), release["generation"]
    scope = release["scope_id"]
    counts = Counter(opened=0, closed=0, unchanged=0, no_decision=0)
    with _transaction(ledger) as db:
        db.execute(_STATE)
        db.execute(_SESSIONS)
        for basin, locations in sorted(grouped.items()):
            key = scope, basin
            previous = db.execute(
                "SELECT * FROM adaptive_basin WHERE scope_id=? AND basin_id=?", key,
            ).fetchone()
            if previous is not None and rank <= (previous["target_time"], previous["generation"]):
                counts["unchanged"] += 1
                continue
            lower = previous["lower_count"] if previous else 0
            lower_target = previous["lower_target"] if previous else None
            cooldown = previous["cooldown_until"] if previous else 0
            row = assessments.get(basin, {})
            valid = row.get("threshold_version") == threshold_version and row.get("data_status") == "OK"
            level = row.get("priority_level") if valid else None
            if level == "PRIORITY_REVIEW":
                lower, lower_target = 0, None
                if current >= cooldown:
                    counts["opened"] += _renew_sessions(db, key, locations, current, expires)
            elif level in {"MONITOR", "NOT_FLAGGED"} and lower_target != rank[0]:
                lower, lower_target = lower + 1, rank[0]
                if lower >= 2:
                    closed = _close_sessions(db, key, current)
                    counts["closed"] += closed
                    if closed:
                        cooldown = current + COOLDOWN_SECONDS
            else:
                counts["no_decision"] += 1
            db.execute(
                "INSERT OR REPLACE INTO adaptive_basin VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (*key, release["release_id"], f"{POLICY_VERSION}:{threshold_version}",
                 *rank, lower, lower_target, cooldown),
            )
    return {"status": "RECONCILED", "release_id": release["release_id"], **counts}


def _renew_sessions(db, key, locations, current, expires):
    active = dict(db.execute("""
        SELECT s.location_id, s.session_id FROM adaptive_session a JOIN session s USING (session_id)
        WHERE a.scope_id=? AND a.basin_id=? AND s.closed_at IS NULL AND s.expires_at>?
    """, (*key, current)).fetchall())
    opened = 0
    for location, point in locations.items():
        if location in active:
            db.execute("UPDATE session SET expires_at=? WHERE session_id=?", (expires, active[location]))
        else:
            session = _insert_session(db, point.basin_id, location, point.latitude, point.longitude,
                                      None, current, expires - current)
            db.execute("INSERT INTO adaptive_session VALUES (?, ?, ?)", (*key, session))
            opened += 1
    for location in active.keys() - locations.keys():
        db.execute("UPDATE session SET closed_at=? WHERE session_id=?", (current, active[location]))
    return opened


def _close_sessions(db, key, current):
    return db.execute("""
        UPDATE session SET closed_at=? WHERE closed_at IS NULL AND expires_at>? AND session_id IN (
            SELECT session_id FROM adaptive_session WHERE scope_id=? AND basin_id=?
        )
    """, (current, current, *key)).rowcount
