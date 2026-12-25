"""Trace published snapshots using the recorded audit edges."""

import json

from flashflood_data.serving.events import _BASIN, _EVENT, _EVIDENCE, _event_rows, _pins
from flashflood_data.serving.impact.repository import UnknownRelease
from flashflood_data.serving.replay.api import _PUBLISHED_REPLAY, _RUNS
from flashflood_data.serving.trino import ServingUnavailable, TrinoTableMissing, sql_text

_PAGE_SIZE = 100


def _table_aliases(name):
    namespace, _, rest = name.partition(".")
    if namespace in {"flood_lakehouse", "lakehouse"}:
        name = rest
    if name.count(".") == 1:
        return [name, "flood_lakehouse." + name, "lakehouse." + name]
    return [name]


def _snapshot(table, snapshot, role, pipeline_run_id=None):
    return {
        "table_name": table, "snapshot_id": str(int(snapshot)), "role": role,
        "pipeline_run_id": pipeline_run_id,
    }


def _manifest_refs(pins, role, run_id=None):
    return [_snapshot(pin["table_name"], pin["iceberg_snapshot_id"], role, run_id) for pin in pins]


def _event_outputs(repository, scope, event_id):
    version = repository.basin_scope(scope)["basin_version"]
    pins = _pins(repository, "silver_flood_events", (_EVENT, _BASIN, _EVIDENCE))
    events = _event_rows(repository, pins, version, event_id=event_id)
    if not events:
        return [], {}
    rows = repository.trino.query(f"""
        WITH published_event AS (
            SELECT p.pipeline_run_id
            FROM lakehouse.meta.pipeline_runs p
            JOIN lakehouse.meta.table_snapshot_ref s ON s.pipeline_run_id = p.pipeline_run_id
            WHERE p.job_name = 'silver_flood_events' AND p.status IN ('succeeded', 'succeeded_with_warning')
              AND s.role = 'output' AND s.table_name = {sql_text(_EVENT)}
              AND s.iceberg_snapshot_id = {pins[_EVENT]}
            ORDER BY p.published_at DESC NULLS LAST, p.pipeline_run_id LIMIT 1
        )
        SELECT table_name, iceberg_snapshot_id, pipeline_run_id FROM lakehouse.meta.table_snapshot_ref
        WHERE role = 'output' AND pipeline_run_id IN (SELECT pipeline_run_id FROM published_event)
        ORDER BY table_name, iceberg_snapshot_id LIMIT {_PAGE_SIZE + 1}
    """, max_rows=_PAGE_SIZE + 1)
    return [_snapshot(row["table_name"], row["iceberg_snapshot_id"], "output", row["pipeline_run_id"])
            for row in rows], {"event_revision": events[0]["event_revision"]}


def _lineage_roots(repository, scope, kind, identifier, table, snapshot):
    if kind == "release":
        release = repository.get(identifier)
        if release.scope_id != scope:
            raise UnknownRelease("Release is outside the selected scope")
        return (
            _manifest_refs([ref.model_dump() for ref in release.output_snapshot_refs], "output", identifier),
            {"manifest_inputs": _manifest_refs([ref.model_dump() for ref in release.input_snapshot_refs], "input")},
        )
    if kind == "replay":
        rows = repository.trino.query(f"""
            SELECT pipeline_run_id, slot_snapshot_id, input_snapshot_refs
            FROM {_RUNS} WHERE {_PUBLISHED_REPLAY} AND spatial_scope_id = {sql_text(scope)}
              AND replay_run_id = {sql_text(identifier)}
            LIMIT 2
        """, max_rows=2)
        if not rows:
            return [], {}
        if len(rows) != 1:
            raise ServingUnavailable("Published replay identifier is duplicated")
        row = rows[0]
        return (
            [_snapshot("gold.flood_replay_slot", row["slot_snapshot_id"], "output", row["pipeline_run_id"])],
            {"manifest_inputs": _manifest_refs(json.loads(row["input_snapshot_refs"]), "input")},
        )
    if kind == "event":
        return _event_outputs(repository, scope, identifier)
    return [_snapshot(table, snapshot, "requested")], {}


def _root_values(roots):
    return ", ".join(
        f"({position}, {sql_text(alias)}, BIGINT '{root['snapshot_id']}', "
        f"{sql_text(root['pipeline_run_id']) if root['pipeline_run_id'] else 'CAST(NULL AS varchar)'})"
        for position, root in enumerate(roots)
        for alias in _table_aliases(root["table_name"])
    )


def lineage_report(repository, *, scope, kind, identifier=None, table=None, snapshot=None, offset=0):
    report = {"status": "NO_DATA", "kind": kind, "id": identifier, "roots": [], "edges": [], "has_more": False}
    try:
        roots, context = _lineage_roots(repository, scope, kind, identifier, table, snapshot)
    except (TrinoTableMissing, UnknownRelease):
        return report
    except (ServingUnavailable, KeyError, TypeError, ValueError):
        return {**report, "status": "UNAVAILABLE"}
    if not roots:
        return {**report, **context}
    truncated_roots = len(roots) > _PAGE_SIZE
    roots = roots[:_PAGE_SIZE]
    base = f"""
        WITH requested (root_position, table_name, snapshot_id, pipeline_run_id) AS (VALUES {_root_values(roots)})
    """
    try:
        refs = repository.trino.query(base + f"""
            SELECT DISTINCT r.root_position, ref.pipeline_run_id, ref.role, ref.quality_status,
                   p.job_name, p.status AS run_status, p.orchestrator_run_id,
                   p.code_git_sha, p.image_digest, p.config_hash, p.parameter_set_id,
                   to_iso8601(p.started_at) AS run_started_at
            FROM requested r JOIN lakehouse.meta.table_snapshot_ref ref
              ON r.table_name = ref.table_name AND r.snapshot_id = ref.iceberg_snapshot_id
                AND (r.pipeline_run_id IS NULL OR r.pipeline_run_id = ref.pipeline_run_id)
                AND (r.pipeline_run_id IS NULL OR ref.role = 'output')
            LEFT JOIN lakehouse.meta.pipeline_runs p ON p.pipeline_run_id = ref.pipeline_run_id
            ORDER BY r.root_position, ref.role DESC, ref.pipeline_run_id LIMIT {_PAGE_SIZE + 1}
        """, max_rows=_PAGE_SIZE + 1)
    except TrinoTableMissing:
        return {**report, **context, "roots": roots}
    except ServingUnavailable:
        return {**report, **context, "roots": roots, "status": "UNAVAILABLE"}
    for root in roots:
        root["runs"] = []
    for ref in refs[:_PAGE_SIZE]:
        roots[ref.pop("root_position")]["runs"].append(ref)
    try:
        edges = repository.trino.query(base + f""", matched AS (
            SELECT DISTINCT r.root_position, e.*
            FROM requested r JOIN lakehouse.meta.lineage_edges e
              ON r.table_name = e.output_table AND r.snapshot_id = e.output_snapshot_id
                AND (r.pipeline_run_id IS NULL OR r.pipeline_run_id = e.pipeline_run_id)
        )
        SELECT e.root_position, e.lineage_edge_id, e.pipeline_run_id, e.input_kind, e.input_object_id,
               o.source_id AS input_source_id, e.input_table, cast(e.input_snapshot_id AS varchar) AS input_snapshot_id,
               e.output_table, cast(e.output_snapshot_id AS varchar) AS output_snapshot_id,
               e.transform_role, e.mapping_version, to_iso8601(e.created_at) AS created_at
        FROM matched e
        LEFT JOIN lakehouse.meta.source_objects o ON o.object_id = e.input_object_id
        ORDER BY e.root_position, e.lineage_edge_id OFFSET {offset} LIMIT {_PAGE_SIZE + 1}
        """, max_rows=_PAGE_SIZE + 1)
    except TrinoTableMissing:
        return {**report, **context, "roots": roots}
    except ServingUnavailable:
        return {**report, **context, "roots": roots, "status": "DEGRADED"}
    return {
        **report, **context, "roots": roots, "edges": edges[:_PAGE_SIZE],
        "status": "OK" if edges else "NO_DATA", "has_more": len(edges) > _PAGE_SIZE,
        "audit_truncated": truncated_roots or len(refs) > _PAGE_SIZE,
    }
