"""Read reviewed flood events and their evidence from audited Silver snapshots."""

import json
from urllib.parse import urlsplit

from fastapi import APIRouter, Request
from neo4j import Query as Cypher
from neo4j import RoutingControl
from neo4j.exceptions import DriverError, Neo4jError

from flashflood_data.serving.impact.api import BasinId, Identifier, Repository
from flashflood_data.serving.impact.repository import UnknownRelease
from flashflood_data.serving.replay.api import list_replays, replay_timeline
from flashflood_data.serving.trino import ServingUnavailable, sql_text
from flashflood_data.shared.graph_identity import identifier

router = APIRouter(prefix="/api/v1/events")
_EVENT = "silver.observed_flood_event"
_BASIN = "silver.event_basin"
_EVIDENCE = "silver.event_evidence"
_MENTION = "silver.flood_event_mention"
_DOCUMENT = "silver.source_document"
_ADMIN = "bronze.admin_boundary_raw"


def _pins(repository, job, tables, *, inputs=(), output_snapshot=None):
    snapshot = f"AND s.iceberg_snapshot_id = {int(output_snapshot)}" if output_snapshot else ""
    input_filter = (
        f"OR (role = 'input' AND table_name IN ({', '.join(map(sql_text, inputs))}))"
        if inputs else ""
    )
    rows = repository.trino.query(f"""
        WITH builds AS (
            SELECT p.pipeline_run_id FROM lakehouse.meta.pipeline_runs p
            WHERE p.job_name = {sql_text(job)} AND p.status IN ('succeeded', 'succeeded_with_warning')
              AND EXISTS (SELECT 1 FROM lakehouse.meta.table_snapshot_ref s
                WHERE s.pipeline_run_id = p.pipeline_run_id AND s.role = 'output'
                  AND s.table_name = {sql_text(tables[0])} {snapshot})
            ORDER BY p.published_at DESC NULLS LAST, p.pipeline_run_id DESC LIMIT 1
        )
        SELECT table_name, iceberg_snapshot_id FROM lakehouse.meta.table_snapshot_ref
        WHERE pipeline_run_id IN (SELECT pipeline_run_id FROM builds)
          AND ((role = 'output' AND table_name IN ({', '.join(map(sql_text, tables))})) {input_filter})
    """, max_rows=len(tables) + len(inputs))
    pins = {row["table_name"]: int(row["iceberg_snapshot_id"]) for row in rows}
    if not set(tables) <= pins.keys():
        raise ServingUnavailable("Audited event data is unavailable")
    return pins


def _event_pins(repository, *, output_snapshot=None):
    return _pins(
        repository, "silver_flood_events", (_EVENT, _BASIN, _EVIDENCE),
        inputs=(_ADMIN, _MENTION, _DOCUMENT), output_snapshot=output_snapshot,
    )


def _event_rows(repository, pins, basin_version, *, event_id=None, revision=None, basin_id=None, linked_only=False):
    conditions = ["e.review_status = 'accepted'", "e.quality_status IN ('passed', 'warning')"]
    if event_id:
        conditions.append("e.flood_event_id = " + sql_text(event_id))
    conditions.append("e.is_current" if revision is None else f"e.event_revision = {int(revision)}")
    if basin_id:
        conditions.append("b.basin_id = " + sql_text(basin_id))
    return repository.trino.query(f"""
        SELECT e.flood_event_id, e.event_revision, e.event_type,
               to_iso8601(e.start_time) AS start_time, to_iso8601(e.end_time) AS end_time,
               e.time_precision, e.admin_id, e.geometry_kind, e.footprint_verified,
               e.casualties, e.affected_population, count(DISTINCT b.basin_id) AS basins
        FROM lakehouse.{_EVENT} FOR VERSION AS OF {pins[_EVENT]} e
        LEFT JOIN lakehouse.{_BASIN} FOR VERSION AS OF {pins[_BASIN]} b
          ON e.flood_event_id = b.flood_event_id AND e.event_revision = b.event_revision
          AND b.basin_version = {sql_text(basin_version)}
        WHERE {' AND '.join(conditions)}
        GROUP BY 1,2,3,4,5,6,7,8,9,10,11
        {"HAVING count(DISTINCT b.basin_id) > 0" if linked_only else ""}
        ORDER BY start_time DESC NULLS LAST, e.event_revision DESC, e.flood_event_id
        LIMIT 51
    """, max_rows=51)


def _label_communes(repository, rows, pins):
    admin_ids = sorted({row["admin_id"] for row in rows if row.get("admin_id")})
    if not admin_ids or _ADMIN not in pins:
        return
    names = repository.trino.query(f"""
        SELECT source_id || ':' || source_feature_id AS admin_id,
               max(json_extract_scalar(source_fields_json, '$.a03_ten')) AS admin_name
        FROM lakehouse.{_ADMIN} FOR VERSION AS OF {pins[_ADMIN]}
        WHERE quality_status IN ('passed', 'warning')
          AND source_id || ':' || source_feature_id IN ({', '.join(map(sql_text, admin_ids))})
        GROUP BY 1
        HAVING count(DISTINCT json_extract_scalar(source_fields_json, '$.a03_ten')) = 1
    """, max_rows=len(admin_ids))
    indexed = {row["admin_id"]: row["admin_name"] for row in names}
    for row in rows:
        row["admin_name"] = indexed.get(row.get("admin_id"))


@router.get("")
def events(repository: Repository, scope_id: Identifier, basin_id: BasinId | None = None, linked_only: bool = False):
    context = repository.basin_scope(scope_id)
    version = context["basin_version"]
    pins = _event_pins(repository)
    rows = _event_rows(repository, pins, version, basin_id=basin_id, linked_only=linked_only)
    _label_communes(repository, rows, pins)
    runs = defaultdict_runs(list_replays(repository, scope_id)["runs"])
    for row in rows:
        row["replay_runs"] = runs.get((row["flood_event_id"], row["event_revision"]), [])
    return {"events": rows[:50], "truncated": len(rows) > 50}


def defaultdict_runs(runs):
    indexed = {}
    for run in runs:
        indexed.setdefault((run["flood_event_id"], run["event_revision"]), []).append(run["replay_run_id"])
    return indexed


def safe_source_url(value):
    if not isinstance(value, str) or not value:
        return None
    try:
        url = urlsplit(value)
    except ValueError:
        return None
    return value if url.scheme in ("http", "https") and url.hostname and not url.username and not url.password else None


def _source_evidence(row):
    fields = row.pop("source_fields_json", None)
    if row.pop("document_type") == "historical":
        original = json.loads(fields or "{}").get("original_fields", {})
        excerpt = (row["excerpt"] or "").split('{"original_fields":', 1)[0].strip()
        source_name = original.get("Nguồn tin")
        row["excerpt"] = excerpt
        row["source_url"] = row["source_url"] or original.get("Link minh chứng")
        if not row["title"] and isinstance(source_name, str):
            row["title"] = source_name
    row["source_url"] = safe_source_url(row["source_url"])
    return row


@router.get("/{event_id}")
def event_detail(
    repository: Repository, event_id: Identifier, scope_id: Identifier, replay_run_id: Identifier | None = None,
    linked_only: bool = False,
):
    if replay_run_id:
        timeline = replay_timeline(repository, replay_run_id)["run"]
        if timeline["flood_event_id"] != event_id or timeline["spatial_scope_id"] != scope_id:
            raise UnknownRelease("Event does not belong to the replay")
        pins = {item["table_name"]: int(item["iceberg_snapshot_id"]) for item in timeline["input_snapshot_refs"]}
        version = timeline["exposure_context"]["basin_version"]
        revision = timeline["event_revision"]
        if _ADMIN not in pins and _EVENT in pins:
            pins = {**_event_pins(repository, output_snapshot=pins[_EVENT]), **pins}
    else:
        version = repository.basin_scope(scope_id)["basin_version"]
        pins = _event_pins(repository)
        revision = None
    if not {_EVENT, _BASIN, _EVIDENCE, _MENTION, _DOCUMENT}.issubset(pins):
        raise ServingUnavailable("Event evidence snapshots are unavailable")
    rows = _event_rows(repository, pins, version, event_id=event_id, revision=revision, linked_only=linked_only)
    if not rows:
        raise UnknownRelease("Reviewed event is unavailable")
    _label_communes(repository, rows, pins)
    event = rows[0]
    condition = f"e.flood_event_id = {sql_text(event_id)} AND e.event_revision = {int(event['event_revision'])}"
    evidence = repository.trino.query(f"""
        SELECT e.evidence_role, e.match_confidence, m.place_text, m.time_text,
               substr(m.evidence_text, 1, 700) AS excerpt, d.title, d.source_url,
               d.document_type, d.source_fields_json,
               to_iso8601(d.published_at) AS published_at
        FROM lakehouse.{_EVIDENCE} FOR VERSION AS OF {pins[_EVIDENCE]} e
        JOIN lakehouse.{_MENTION} FOR VERSION AS OF {pins[_MENTION]} m ON m.mention_id = e.mention_id
        JOIN lakehouse.{_DOCUMENT} FOR VERSION AS OF {pins[_DOCUMENT]} d
          ON m.document_id = d.document_id AND m.document_version = d.document_version
        WHERE {condition}
        ORDER BY e.match_confidence DESC, m.mention_id LIMIT 24
    """, max_rows=24)
    basins = repository.trino.query(f"""
        SELECT e.basin_id, e.relation_type, e.confidence, e.footprint_verified, e.affected_area_km2
        FROM lakehouse.{_BASIN} FOR VERSION AS OF {pins[_BASIN]} e
        WHERE {condition} AND e.basin_version = {sql_text(version)}
        ORDER BY e.confidence DESC, e.basin_id LIMIT 179
    """, max_rows=179)
    return {"event": event, "evidence": [_source_evidence(row) for row in evidence], "basins": basins,
            "event_snapshot_id": str(pins[_EVENT])}


@router.get("/{event_id}/graph")
def event_graph(
    request: Request, repository: Repository, event_id: Identifier, scope_id: Identifier, revision: int,
):
    """Return an exact event on the latest graph, never an earlier revision as a fallback."""
    driver = getattr(request.app.state, "kg_driver", None)
    if driver is None:
        return {"status": "UNAVAILABLE"}
    version = repository.basin_scope(scope_id)["basin_version"]
    pins = _pins(repository, "silver_flood_events", (_EVENT, _BASIN, _EVIDENCE))
    query = """
        MATCH (g:KG_GRAPH_VERSION {status:'READY',scope_id:$scope,basin_version:$version})
        WITH g ORDER BY g.published_at DESC, g.graph_version DESC LIMIT 1
        MATCH (e:KG_NODE {graph_version:g.graph_version,node_id:$node,business_key:$event,
            business_version:$revision,review_status:'accepted',source_snapshot_id:$snapshot})
        WHERE e:FloodEventNode
        OPTIONAL MATCH (d:SourceDocumentNode)-[m:MENTIONS]->(e)
        WHERE d.graph_version=g.graph_version AND m.graph_version=g.graph_version
        WITH g,e,collect(DISTINCT coalesce(d.display_name,d.business_key))[..10] AS documents
        OPTIONAL MATCH (e)-[r:AFFECTS|EVENT_LOCATION_REF]->(b:BasinNode)
        WHERE b.graph_version=g.graph_version AND r.graph_version=g.graph_version
        RETURN g.graph_version AS graph_version, documents,
            collect(DISTINCT b{.basin_id, relation:type(r)})[..200] AS basins
    """
    try:
        rows, _, _ = driver.execute_query(
            Cypher(query, timeout=6), routing_=RoutingControl.READ,
            scope=scope_id, version=version, event=event_id, revision=str(revision), snapshot=pins[_EVENT],
            node=identifier("FloodEventNode", event_id, str(revision)),
        )
    except (DriverError, Neo4jError):
        return {"status": "UNAVAILABLE"}
    return {"status": "OK", **rows[0].data()} if rows else {"status": "PENDING"}
