"""Conservative event matching and payload-only revision management."""

from __future__ import annotations

import json
from dataclasses import dataclass

from flashflood_data.pipelines.flood_events.document_revision import utc_timestamp
from flashflood_data.pipelines.flood_events.normalize import digest
from flashflood_data.pipelines.flood_events.serialization import dumps

_FACTS = ("severity", "casualties", "affected_population", "damage_value", "damage_unit")


@dataclass(frozen=True)
class EventMatchDecision:
    action: str
    flood_event_id: str | None
    confidence: float


def match_event(mention, current_events, *, auto_match_threshold=0.9, auto_new_threshold=0.3):
    if not 0 <= auto_new_threshold < auto_match_threshold <= 1:
        raise ValueError("invalid event matching thresholds")
    if (
        mention.get("review_status") != "accepted"
        or not mention.get("admin_id")
        or mention.get("time_precision") not in {"day", "exact", "range"}
    ):
        return EventMatchDecision("needs_review", None, 0.5)
    start, end = utc_timestamp(mention["start_time"]), utc_timestamp(mention["end_time"])
    if start is None or end is None:
        return EventMatchDecision("needs_review", None, 0.5)
    matches = []
    for event in current_events:
        if (
            event["event_type"] != mention["event_type"]
            or event.get("admin_id") != mention["admin_id"]
        ):
            continue
        a, b = utc_timestamp(event.get("start_time")), utc_timestamp(event.get("end_time"))
        if a and b and max(a, start) < min(b, end):
            matches.append(event)
    if len(matches) > 1:
        return EventMatchDecision("needs_review", None, 0.5)
    if matches:
        score = 1.0
        return EventMatchDecision(
            "auto_match" if score >= auto_match_threshold else "needs_review",
            matches[0]["flood_event_id"],
            score,
        )
    return EventMatchDecision("auto_new", None, 0.0)


def _updated_total(mentions):
    """Use a later, explicit cumulative total only when chronology is unambiguous."""
    amounts = []
    for mention in mentions:
        value = mention.get("damage_value")
        if value is None:
            continue
        facts = json.loads(mention.get("raw_facts_json") or "{}")
        if mention.get("damage_unit") != "VND" or not facts.get("published_at"):
            return None
        published = utc_timestamp(facts["published_at"])
        if published < utc_timestamp(mention["start_time"]):
            return None
        amounts.append((published, value, facts.get("damage_total_update") is True))
    latest = max(t for t, _, _ in amounts)
    totals = {v for t, v, _ in amounts if t == latest}
    if len(totals) != 1 or not any(t == latest and updated for t, _, updated in amounts):
        return None
    total = next(iter(totals))
    if total < max(v for _, v, _ in amounts):
        return None
    return total, latest.isoformat()


def consolidate_event(
    mentions, previous=None, *, merge_policy_version="v2", match_policy_version="v2"
):
    if not mentions:
        raise ValueError("event requires mention evidence")
    ordered = sorted(mentions, key=lambda row: row["mention_id"])
    if len({(m["event_type"], m.get("admin_id")) for m in ordered}) != 1:
        raise ValueError("event mentions must share resolved scope and type")
    anchor = ordered[0]
    resolution, facts = {}, {}
    for field in _FACTS:
        values = sorted({m[field] for m in ordered if m.get(field) is not None}, key=str)
        facts[field] = values[0] if len(values) == 1 else None
        resolution[field] = {
            "status": "conflict" if len(values) > 1 else "agreed" if values else "unknown",
            "values": values,
        }
    if resolution["damage_value"]["status"] == "conflict" and facts["damage_unit"] == "VND":
        update = _updated_total(ordered)
        if update:
            facts["damage_value"], published_at = update
            resolution["damage_value"].update(status="updated_total", published_at=published_at)
    starts = [utc_timestamp(m["start_time"]) for m in ordered if m.get("start_time")]
    ends = [utc_timestamp(m["end_time"]) for m in ordered if m.get("end_time")]
    # Prefer verified footprint, then point, then administrative reference.
    geometry = min(
        ordered,
        key=lambda m: (
            {"footprint": 0, "point": 1, "admin": 2}.get(m.get("geometry_kind"), 3),
            m["mention_id"],
        ),
    )
    verified = geometry.get("geometry_kind") == "footprint" and geometry.get(
        "footprint_verified", False
    )
    payload = dict(
        event_type=anchor["event_type"],
        admin_id=anchor.get("admin_id"),
        start_time=min(starts) if starts else None,
        end_time=max(ends) if ends else None,
        time_precision=anchor["time_precision"]
        if len({m["time_precision"] for m in ordered}) == 1
        else "range",
        geometry_wkb=geometry.get("geometry_wkb"),
        geometry_kind=geometry.get("geometry_kind"),
        crs=geometry.get("crs"),
        footprint_verified=verified,
        **facts,
        fact_resolution_json=json.dumps(
            resolution, ensure_ascii=False, sort_keys=True, separators=(",", ":")
        ),
    )
    payload_hash = digest(json.loads(dumps(payload)))
    unchanged = previous and previous["canonical_payload_hash"] == payload_hash
    return {
        **payload,
        "flood_event_id": previous["flood_event_id"]
        if previous
        else digest(["flood-event", anchor["mention_id"]]),
        "event_revision": previous["event_revision"] + (0 if unchanged else 1) if previous else 1,
        "canonical_payload_hash": payload_hash,
        "review_status": "needs_review"
        if any(r["status"] == "conflict" for r in resolution.values())
        else "accepted",
        "is_current": True,
        "match_policy_version": match_policy_version,
        "merge_policy_version": merge_policy_version,
        "quality_status": "warning"
        if any(r["status"] == "conflict" for r in resolution.values())
        else "passed",
    }


def consolidate_scope(mentions, previous_events=(), *, config=None):
    """Spark grouped adapter; deterministic clustering, evidence and review output."""
    current = {e["flood_event_id"]: e for e in previous_events if e.get("is_current", True)}
    previous_by_id = current.copy()
    groups, review, seen = {}, [], set()
    # First match existing events, then match newly formed anchors as the scope is scanned.
    for mention in sorted(
        mentions, key=lambda m: (str(m.get("start_time") or ""), m["mention_id"])
    ):
        if mention["mention_id"] in seen:
            continue
        seen.add(mention["mention_id"])
        kwargs = (
            {}
            if config is None
            else {
                "auto_match_threshold": config.auto_match_threshold,
                "auto_new_threshold": config.auto_new_threshold,
            }
        )
        decision = match_event(mention, list(current.values()), **kwargs)
        if decision.action == "needs_review":
            review.append(mention)
            continue
        event_id = decision.flood_event_id or digest(["flood-event", mention["mention_id"]])
        groups.setdefault(event_id, []).append(mention)
        # Keep the previous interval through matching. Recomputing from the first
        # shorter report can split an existing multi-day event on a retry.
        start = utc_timestamp(mention["start_time"])
        end = utc_timestamp(mention["end_time"])
        if event_id in current:
            start = min(start, utc_timestamp(current[event_id]["start_time"]))
            end = max(end, utc_timestamp(current[event_id]["end_time"]))
        current[event_id] = {
            "flood_event_id": event_id,
            "admin_id": mention["admin_id"],
            "event_type": mention["event_type"],
            "start_time": start,
            "end_time": end,
        }
    events, evidence = [], []
    for event_id in sorted(groups):
        event = consolidate_event(
            groups[event_id],
            previous_by_id.get(event_id),
            merge_policy_version=config.merge_policy_version if config else "v2",
            match_policy_version=config.match_policy_version if config else "v2",
        )
        event["flood_event_id"] = event_id
        events.append(event)
        for mention in groups[event_id]:
            evidence.append(
                {
                    "flood_event_id": event_id,
                    "event_revision": event["event_revision"],
                    "mention_id": mention["mention_id"],
                    "evidence_role": "supports",
                    "match_confidence": 1.0,
                    "match_policy_version": event["match_policy_version"],
                    "quality_status": mention["quality_status"],
                }
            )
    return events, evidence, review
