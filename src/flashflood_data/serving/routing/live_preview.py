"""Serve impact and routes pinned to one current provisional Live assessment."""

import json
import os
from datetime import UTC, datetime, timedelta

from redis import Redis

from flashflood_data.live.gold_reference import load_gold_reference
from flashflood_data.live.grid_cache import trial_key
from flashflood_data.live.simulation_preview import basin_preview_summary
from flashflood_data.live.threshold_policy import read_reference
from flashflood_data.pipelines.gold_basin_flood_assessment.live_pdir import plan_current
from flashflood_data.pipelines.gold_basin_flood_assessment.publish import prepare_sets
from flashflood_data.pipelines.gold_basin_flood_assessment.runtime import build_runtime
from flashflood_data.pipelines.gold_impact.runtime import impact_runtime
from flashflood_data.serving.routing.preview import evaluate
from flashflood_data.shared.simulation_preview import LivePreviewRequest


class LivePreviewChanged(ValueError):
    """The requested Live assessment has expired or been replaced."""


def _current(db, request, now):
    document = json.loads(db.get(trial_key(request.scope_id)) or "null")
    if not document or not document.get("graph_version"):
        raise LivePreviewChanged("No current Live assessment with an audited graph")
    target = datetime.fromisoformat(document["target_time"])
    if (
        document["scope_id"] != request.scope_id
        or document["publication"] != "PROVISIONAL"
        or not target <= now < target + timedelta(hours=3)
        or (request.revision is not None and request.revision != document["revision"])
        or (request.graph_version is not None and request.graph_version != document["graph_version"])
        or (request.query is not None and request.query.target_time != target)
    ):
        raise LivePreviewChanged("Live preview no longer matches the assessment")
    return document


def _inputs(runtime, frame, reference_set_id):
    assessment = build_runtime()
    reference = load_gold_reference(assessment, read_reference(assessment.root), reference_set_id)
    plan, candidates = plan_current(frame, reference)
    (assessment_set,) = prepare_sets(plan, candidates)
    cutoff = datetime.fromisoformat(frame["as_of_time"])
    selected = next(runtime.inputs._graphs(cutoff, frame["graph_version"]), None)
    if selected is None:
        raise LivePreviewChanged("The Live assessment graph is unavailable")
    graph, pins = selected
    if (
        graph["scope_id"] != frame["scope_id"]
        or graph["basin_version"] != frame["basin_version"]
        or runtime.inputs._graph_basins(graph, pins) != set(plan["basin_ids"])
    ):
        raise LivePreviewChanged("The graph does not cover the Live assessment scope")
    return graph, pins, assessment_set


def _summary_key(frame):
    return f"{trial_key(frame['scope_id'])}:impact:{frame['revision']}"


def _summary(db, runtime, frame, graph, pins, assessment_set):
    key = _summary_key(frame)
    if payload := db.get(key):
        return json.loads(payload)
    cutoff = datetime.fromisoformat(frame["as_of_time"])
    snapshot, match, facts, transitions = runtime.inputs._road_evidence(cutoff, cutoff, graph["road_version"])
    expiry = min([datetime.fromisoformat(frame["target_time"]) + timedelta(hours=3), *transitions])
    if expiry <= datetime.now(UTC):
        raise LivePreviewChanged("The provisional road evidence has expired")
    rows = assessment_set.rows
    summary = {
        "scope_id": frame["scope_id"], "target_time": frame["target_time"], "revision": frame["revision"],
        "basin_version": frame["basin_version"], "graph_version": frame["graph_version"],
        "preview_id": f"live-preview-{frame['revision']}", "result_stage": "PROVISIONAL",
        "assessment_set_id": assessment_set.set_id, "expires_at": expiry.isoformat(),
        "basins": basin_preview_summary(runtime, frame, graph, pins, rows),
        "priorities": {
            row["basin_id"]: {"priority_level": row["priority_level"], "data_status": row["data_status"]}
            for row in rows
        },
        "road_evidence": [snapshot, match, facts],
    }
    payload = json.dumps(summary, allow_nan=False)
    if db.set(key, payload, nx=True, pxat=int(expiry.timestamp() * 1000)):
        return summary
    return json.loads(db.get(key) or payload)


def _response(service, db, runtime, request, frame, reference_set_id):
    graph, pins, assessment_set = _inputs(runtime, frame, reference_set_id)
    summary = _summary(db, runtime, frame, graph, pins, assessment_set)
    if summary["assessment_set_id"] != assessment_set.set_id or summary["graph_version"] != graph["graph_version"]:
        raise LivePreviewChanged("The impact preview does not match the current assessment")
    result = {key: value for key, value in summary.items() if key != "road_evidence"}
    if request.query is not None:
        detail = evaluate(
            service, runtime, request, frame, summary["basins"],
            prepared=(graph, pins, assessment_set.rows), road_evidence=summary["road_evidence"],
        )
        result = {
            **detail,
            **{key: summary[key] for key in (
                "preview_id", "result_stage", "scope_id", "target_time", "revision", "graph_version", "expires_at",
            )},
        }
    now = datetime.now(UTC)
    latest = _current(db, request, now)
    if latest["revision"] != frame["revision"] or datetime.fromisoformat(summary["expires_at"]) <= now:
        raise LivePreviewChanged("Live changed while serving the preview")
    return result


def serve_live_preview(service, payload):
    reference_set_id = os.getenv("LIVE_PDIR_REFERENCE_SET_ID")
    if os.getenv("DASHBOARD_LIVE_TRIAL_ENABLED") != "true" or not reference_set_id:
        raise LivePreviewChanged("Live impact preview is unavailable")
    request = LivePreviewRequest.model_validate(payload)
    with Redis.from_url(
        os.environ.get("LIVE_REDIS_URL", "redis://redis:6379/0"), decode_responses=True, socket_timeout=3,
    ) as db:
        frame = _current(db, request, datetime.now(UTC))
        if request.query is None and (cached := db.get(_summary_key(frame))):
            result = json.loads(cached)
            now = datetime.now(UTC)
            latest = _current(db, request, now)
            if latest["revision"] != frame["revision"] or datetime.fromisoformat(result["expires_at"]) <= now:
                raise LivePreviewChanged("Live changed while serving the preview")
            return {key: value for key, value in result.items() if key != "road_evidence"}
        with impact_runtime() as runtime:
            return _response(service, db, runtime, request, frame, reference_set_id)
