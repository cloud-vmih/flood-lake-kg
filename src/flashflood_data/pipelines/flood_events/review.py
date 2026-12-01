"""Read-only fixture/pilot runner using the same executor domain functions."""

from flashflood_data.pipelines.flood_events.basin_link import link_event_basins
from flashflood_data.pipelines.flood_events.consolidate import consolidate_scope
from flashflood_data.pipelines.flood_events.document_revision import (
    select_current_document_revisions,
)
from flashflood_data.pipelines.flood_events.extractors.rules import RuleMentionExtractor
from flashflood_data.pipelines.flood_events.gazetteer import resolve_mention
from flashflood_data.pipelines.flood_events.normalize import normalize_source_document
from flashflood_data.pipelines.flood_events.quality import validate_mention
from flashflood_data.pipelines.flood_events.reader import attach_source_provenance


def review_batch(
    *,
    news_rows=(),
    historical_rows=(),
    source_objects=(),
    admin_records=(),
    basins=(),
    previous_events=(),
    admin_snapshot_id=1,
):
    inventory = {}
    for row in source_objects:
        if row["object_id"] in inventory:
            raise ValueError("duplicate inventory object identity")
        inventory[row["object_id"]] = row
    news = [attach_source_provenance(r, inventory.get(r["object_id"])) for r in news_rows]
    history = [attach_source_provenance(r, inventory.get(r["object_id"])) for r in historical_rows]
    selected = select_current_document_revisions(news, history)
    documents, mentions, rejected = [], [], []
    for row in selected:
        document = normalize_source_document(row)
        documents.append(document)
        for candidate in RuleMentionExtractor().extract(document):
            mention = resolve_mention(candidate, admin_records, admin_snapshot_id)
            failures = validate_mention(mention, document)
            if failures:
                rejected.append({"mention": mention, "rule_ids": failures})
            else:
                mentions.append(mention)
    events, evidence, review = consolidate_scope(mentions, previous_events)
    links = [link for event in events for link in link_event_basins(event, basins)]
    return {
        "documents": documents,
        "mentions": mentions,
        "events": events,
        "evidence": evidence,
        "basin_links": links,
        "needs_review": review,
        "rejected": rejected,
    }


def adoption_report(result):
    """Trace each source record to all mention/event/basin evidence without hiding gaps."""
    rows = []
    for document in result["documents"]:
        mentions = [
            m
            for m in result["mentions"]
            if (m["document_id"], m["document_version"])
            == (document["document_id"], document["document_version"])
        ]
        mention_ids = {m["mention_id"] for m in mentions}
        edges = [e for e in result["evidence"] if e["mention_id"] in mention_ids]
        event_ids = {e["flood_event_id"] for e in edges}
        rows.append(
            {
                "object_id": document["object_id"],
                "source_record_id": document["source_record_id"],
                "document_id": document["document_id"],
                "document_version": document["document_version"],
                "mention_ids": sorted(mention_ids),
                "events": sorted(event_ids),
                "basin_links": [
                    r for r in result["basin_links"] if r["flood_event_id"] in event_ids
                ],
                "status": "needs_review"
                if not event_ids
                else "linked"
                if any(r["flood_event_id"] in event_ids for r in result["basin_links"])
                else "event_without_basin",
            }
        )
    return rows
