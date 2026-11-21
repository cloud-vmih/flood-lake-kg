"""Run and reconcile the actual historical Bronze through the main Silver runtime."""

import argparse
import json
import re
from collections import Counter
from pathlib import Path

from pyiceberg.expressions import EqualTo

from flashflood_data.pipelines.flood_events.config import gazetteer_identity
from flashflood_data.pipelines.flood_events.gazetteer import normalized_name
from flashflood_data.pipelines.flood_events.runtime import build_flood_silver_runtime

ROOT = Path("/opt/flashflood")
REPORT = ROOT / "dataset/reviews/flood_events/main-silver-reviewed-locations-20261115.json"


def main(*, include_news=False, news_pilot=None):
    runtime = build_flood_silver_runtime(ROOT)
    catalog = runtime.catalog
    source = json.loads(
        (ROOT / "dataset/reviews/flood_events/main-historical-ingest-20261114.json").read_text()
    )
    object_id = source["raw"]["object_id"]
    has_news = catalog.table_exists(("bronze", "news_article_raw"))
    if has_news and not include_news:
        raise ValueError(
            "news Bronze is available; use --include-news to verify all active mentions before events"
        )
    pilot = None
    if include_news:
        landed = json.loads(
            (ROOT / "dataset/reviews/flood_events/main-news-ingest-20261116.json").read_text()
        )
        pilot = json.loads(
            (
                news_pilot
                or ROOT
                / "dataset/reviews/flood_events/news-fulltext-20261116/news-silver-review.json"
            ).read_text()
        )
        assert landed["status"] == pilot["status"] == "passed"

    def rows(name):
        return catalog.load_table(tuple(name.split("."))).scan().to_arrow().to_pylist()

    previous_events = [r for r in rows("silver.observed_flood_event") if r["is_current"]]

    inputs = ("bronze.historical_event_raw", runtime.mentions.admin_input_table, "silver.dim_basin")
    if include_news:
        inputs += ("bronze.news_article_raw",)
    before = {
        name: catalog.load_table(tuple(name.split("."))).current_snapshot().snapshot_id
        for name in inputs
    }
    report = {
        "catalog": catalog.name,
        "extractor_version": runtime.mentions.extractor_version,
        "gazetteer_version": gazetteer_identity(runtime.mentions),
        "input_snapshots_before": before,
    }
    mention_plan = runtime.plan("flood_event_mentions")
    print("RUN main mentions", mention_plan["action"], flush=True)
    runtime.execute(mention_plan, orchestrator_run_id="main-mentions-20261115")
    docs = [
        r
        for r in rows("silver.source_document")
        if r["is_current"] and (include_news or r["object_id"] == object_id)
    ]
    identities = {(r["document_id"], r["document_version"]) for r in docs}
    admin_snapshot = next(
        s["snapshot_id"]
        for s in mention_plan["snapshots"]
        if s["table"] == runtime.mentions.admin_input_table
    )
    mentions = [
        r
        for r in rows("silver.flood_event_mention")
        if (r["document_id"], r["document_version"]) in identities
        and r["extractor_version"] == runtime.mentions.extractor_version
        and r["gazetteer_version"] == gazetteer_identity(runtime.mentions)
        and r["admin_snapshot_id"] == admin_snapshot
    ]
    accepted = [r for r in mentions if r["review_status"] == "accepted"]
    expected_documents = 32 + (pilot["documents"] if pilot else 0)
    expected_mentions = 31 + (pilot["mentions"] if pilot else 0)
    assert len(docs) == expected_documents and len(mentions) == expected_mentions
    if pilot:
        news_documents = {
            (r["document_id"], r["document_version"]) for r in docs if r["document_type"] == "news"
        }
        assert news_documents == {
            (r["document_id"], r["document_version"]) for r in pilot["documents_for_review"]
        }
        news_mentions = [
            r for r in mentions if (r["document_id"], r["document_version"]) in news_documents
        ]
        assert len(news_mentions) == pilot["mentions"] and all(
            r["review_status"] == "needs_review" for r in news_mentions
        )
    assert Counter(r["source_record_id"] for r in accepted) == {"25": 2, "26": 1}, (
        "inspect unexpected accepted locations before event publication"
    )
    resolved = []
    for item in accepted:
        admin_id = item["admin_id"]
        admin_rows = (
            catalog.load_table(tuple(runtime.mentions.admin_input_table.split(".")))
            .scan(
                snapshot_id=admin_snapshot,
                row_filter=EqualTo("source_feature_id", admin_id.split(":", 1)[1]),
                selected_fields=("source_id", "source_feature_id", "source_fields_json"),
            )
            .to_arrow()
            .to_pylist()
        )
        selected = [
            r for r in admin_rows if r["source_id"] + ":" + r["source_feature_id"] == admin_id
        ]
        assert len(selected) == 1
        label = json.loads(selected[0]["source_fields_json"])["a03_ten"]
        bare = re.sub(r"^(xa|phuong|thi tran)\s+", "", normalized_name(label))
        expected_names = {"25": {"chieng so", "song ma"}, "26": {"sop cop"}}
        assert bare in expected_names[item["source_record_id"]]
        assert item["geometry_kind"] == "admin" and item["geometry_wkb"]
        if item["source_record_id"] == "25":
            assert all(
                item[field] is None
                for field in ("casualties", "affected_population", "damage_value")
            )
            assert (
                json.loads(item["raw_facts_json"])["location_review"]["shared_totals_allocated"]
                is False
            )
        resolved.append(
            {"source_record_id": item["source_record_id"], "admin_id": admin_id, "label": label}
        )
    assert len({r["admin_id"] for r in resolved}) == 3
    print(
        f"PASS main mentions: {len(docs)} documents, {len(mentions)} mentions; exactly three accepted historical mentions",
        flush=True,
    )
    report.update(
        documents=len(docs),
        mentions=len(mentions),
        accepted_mentions=3,
        needs_review=len(mentions) - len(accepted),
        resolved_locations=resolved,
    )
    REPORT.parent.mkdir(parents=True, exist_ok=True)
    REPORT.write_text(json.dumps({**report, "status": "mentions_verified"}, indent=2) + "\n")
    event_plan = runtime.plan("silver_flood_events")
    print("RUN main events", event_plan["action"], flush=True)
    runtime.execute(event_plan, orchestrator_run_id="main-events-20261115")
    manifest = json.loads(
        runtime.object_store.read(
            f"{runtime.staging_bucket}/silver/silver_flood_events/{event_plan['pipeline_run_id']}/result.json"
        )
    )
    report["incremental"] = manifest.get("incremental")
    events = [r for r in rows("silver.observed_flood_event") if r["is_current"]]
    assert len(events) == 3 and {r["admin_id"] for r in events} == {r["admin_id"] for r in resolved}
    assert all(r["geometry_kind"] == "admin" for r in events)
    for old in previous_events:
        new = next(r for r in events if r["flood_event_id"] == old["flood_event_id"])
        assert new["canonical_payload_hash"] == old["canonical_payload_hash"]
        assert new["event_revision"] == old["event_revision"]
    event_keys = {(r["flood_event_id"], r["event_revision"]) for r in events}
    accepted_ids = {r["mention_id"] for r in accepted}
    evidence = [
        r
        for r in rows("silver.event_evidence")
        if (r["flood_event_id"], r["event_revision"]) in event_keys
        and r["mention_id"] in accepted_ids
    ]
    links = [
        r
        for r in rows("silver.event_basin")
        if (r["flood_event_id"], r["event_revision"]) in event_keys
    ]
    assert len(evidence) == 3 and {r["mention_id"] for r in evidence} == accepted_ids
    assert {r["flood_event_id"] for r in links} == {r["flood_event_id"] for r in events}
    assert links and all(
        r["affected_area_km2"] is None and r["relation_type"] == "admin_reference" for r in links
    )
    assert len(
        {
            (
                r["flood_event_id"],
                r["event_revision"],
                r["basin_id"],
                r["basin_version"],
                r["relation_type"],
            )
            for r in links
        }
    ) == len(links)
    outputs = (
        "silver.source_document",
        "silver.flood_event_mention",
        "silver.observed_flood_event",
        "silver.event_evidence",
        "silver.event_basin",
    )
    snapshots = {
        name: catalog.load_table(tuple(name.split("."))).current_snapshot().snapshot_id
        for name in outputs
    }
    for pipeline in ("flood_event_mentions", "silver_flood_events"):
        plan = runtime.plan(pipeline)
        assert plan["action"] == "skip"
        assert (
            runtime.execute(plan, orchestrator_run_id="main-rerun-20261115")["status"] == "skipped"
        )
    assert snapshots == {
        name: catalog.load_table(tuple(name.split("."))).current_snapshot().snapshot_id
        for name in outputs
    }
    after = {
        name: catalog.load_table(tuple(name.split("."))).current_snapshot().snapshot_id
        for name in inputs
    }
    assert before == after
    audit = {}
    for plan in (mention_plan, event_plan):
        run = (
            catalog.load_table(("meta", "pipeline_runs"))
            .scan(row_filter=EqualTo("pipeline_run_id", plan["pipeline_run_id"]))
            .to_arrow()
            .to_pylist()[0]
        )
        assert run["status"] in {"succeeded", "succeeded_with_warning"} and run["published_at"]
        audit[plan["pipeline"]] = {
            "pipeline_run_id": plan["pipeline_run_id"],
            "status": run["status"],
        }
    report.update(
        status="passed",
        current_events=[
            {k: r[k] for k in ("flood_event_id", "event_revision", "admin_id")} for r in events
        ],
        events=3,
        active_evidence_rows=len(evidence),
        total_historical_evidence_rows=len(rows("silver.event_evidence")),
        existing_event_ids_and_revisions_preserved=True,
        basin_links=len(links),
        affected_area_not_inferred=True,
        output_snapshots=snapshots,
        input_snapshots_after=after,
        rerun_skipped=True,
        output_snapshots_unchanged_on_retry=True,
        audit=audit,
    )
    REPORT.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps(report, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=REPORT)
    parser.add_argument("--include-news", action="store_true")
    parser.add_argument("--news-pilot", type=Path)
    args = parser.parse_args()
    REPORT = args.output
    main(include_news=args.include_news, news_pilot=args.news_pilot)
