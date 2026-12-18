"""Verified archived news → shared Raw publisher/inventory → audited Bronze rows."""

import json
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import urlsplit

from pyiceberg.expressions import EqualTo

from flashflood_data.news.archive import PARSER_VERSION, sha256, verified_article
from flashflood_data.pipelines.flood_events.normalize import digest
from flashflood_data.shared.metadata.registry import load_dataset_registry
from flashflood_data.shared.quality.models import QualityFinding
from flashflood_data.shared.quality.policy import load_quality_policy
from flashflood_data.shared.spark.audit import SparkAudit, SparkAuditRequest
from flashflood_data.shared.spark.models import PinnedSnapshot, PublishedSnapshot
from flashflood_data.shared.spark.quality import quality_rows
from flashflood_data.storage.object_store import ObjectPublisher

SOURCE = "flood_news_web"
VERSION = "news-web-v1"
TABLE = "bronze.news_article_raw"
BRONZE_VERSION = PARSER_VERSION + "-published-v1"


def article_identity(record):
    asset = digest([SOURCE, urlsplit(record["canonical_url"]).hostname, record["canonical_url"]])
    object_id = digest(
        {
            "source_id": SOURCE,
            "source_version": VERSION,
            "asset_id": asset,
            "checksum": record["raw_checksum"],
            "selection": {},
            "manifest_schema_version": 1,
        }
    )
    return asset, object_id


def news_run_id(catalog_name, object_id, policy_id):
    return "news-" + digest([catalog_name, object_id, BRONZE_VERSION, policy_id])


def bronze_row(record, *, object_id, run_id):
    if record["parser_version"] != PARSER_VERSION:
        raise ValueError("re-extract archived news with the current parser first")
    if (
        len(record["content_text"]) < 200
        or sha256(record["content_text"].encode()) != record["content_text_checksum"]
    ):
        raise ValueError("news full text is missing or corrupted")
    publisher = urlsplit(record["canonical_url"]).hostname
    if not publisher or urlsplit(record["canonical_url"]).scheme != "https":
        raise ValueError("news requires a canonical HTTPS publisher URL")
    return {
        "object_id": object_id,
        "article_key": digest([SOURCE, publisher, record["canonical_url"]]),
        "source_id": SOURCE,
        "publisher_id": publisher,
        "requested_url": record["requested_url"],
        "final_url": record["final_url"],
        "canonical_url": record["canonical_url"],
        "title": record["title"],
        "article_text": record["content_text"],
        "text_checksum": record["content_text_checksum"],
        "published_at_raw": record.get("published_at_raw"),
        "published_at": record.get("published_at"),
        "author_raw": None,
        "extraction_scope": record["extraction_scope"],
        "keyword_hits_json": "{}",
        "triage_status": "review",
        "triage_reason": "full_text_pending_independent_review",
        "retrieved_at": datetime.fromisoformat(record["retrieved_at"]),
        "extractor_version": PARSER_VERSION,
        "triage_policy_version": "manual-pilot-v1",
        "ingest_run_id": run_id,
        "quality_status": "warning",
    }


def ingest_article(path, *, catalog, tables, inventory, store, meta, root):
    record = verified_article(Path(path), reextract=True)
    asset, object_id = article_identity(record)
    attempt = {
        "ingest_run_id": "news-raw-" + object_id,
        "source_id": SOURCE,
        "asset_id": asset,
        "attempt_no": 1,
        "request_fingerprint": record["raw_checksum"],
        "started_at": datetime.now(UTC),
    }
    meta.record_attempt(**attempt, status="running")
    try:
        result = _ingest_article(
            path,
            record=record,
            catalog=catalog,
            tables=tables,
            inventory=inventory,
            store=store,
            meta=meta,
            root=root,
        )
    except Exception as error:
        try:
            meta.record_attempt(
                **attempt,
                status="failed",
                ended_at=datetime.now(UTC),
                error_code="news_" + type(error).__name__.lower(),
            )
        except Exception as audit_error:  # noqa: BLE001 - preserve the original failure
            error.add_note(f"News landing failure audit also failed: {audit_error}")
        raise
    meta.record_attempt(
        **attempt, status="succeeded", ended_at=datetime.now(UTC), http_status=record["http_status"]
    )
    return result


def _ingest_article(path, *, record, catalog, tables, inventory, store, meta, root):
    # Contracts use catalog model types; defer until storage imports complete.
    from flashflood_data.shared.contracts import SourceObjectRow

    policy = load_quality_policy(root / "config/quality/bronze_flood_news.yaml")
    required = {
        "news_raw_integrity": "fatal",
        "news_text_integrity": "fatal",
        "news_independent_review_pending": "warning",
    }
    if (
        policy.layer != "bronze"
        or {r.rule_id: r.severity for r in policy.rules if r.enabled} != required
    ):
        raise ValueError("news Bronze policy differs from required integrity/review checks")
    asset, object_id = article_identity(record)
    run_id = news_run_id(catalog.name, object_id, policy.policy_id)
    signature = run_id.removeprefix("news-")
    row = bronze_row(record, object_id=object_id, run_id=run_id)
    publisher = ObjectPublisher(store, "raw")
    prefix = f"flood_events/news/{SOURCE}/{VERSION}/{object_id}"
    result = publisher.publish_file(
        Path(path).parent / "response.bin",
        final_key=prefix + "/response.bin",
        run_id=run_id,
        media_type="application/octet-stream",
    )
    if result.checksum != record["raw_checksum"] or result.size_bytes != record["raw_size"]:
        raise ValueError("news response changed during publication")
    manifest = {
        "object_id": object_id,
        "source_id": SOURCE,
        "source_version": VERSION,
        "asset_id": asset,
        "object_uri": result.object_uri,
        "checksum": result.checksum,
        "size_bytes": result.size_bytes,
        "requested_url": record["requested_url"],
        "canonical_url": record["canonical_url"],
        "final_url": record["final_url"],
        "content_type": record["content_type"],
        "content_encoding": record["content_encoding"],
        "charset": record["charset"],
        "retrieved_at": record["retrieved_at"],
    }
    manifest_key = "raw/" + prefix + "/manifest.json"
    if store.exists(manifest_key):
        old = json.loads(store.read(manifest_key))
        if any(
            old[k] != manifest[k] for k in ("object_id", "checksum", "object_uri", "canonical_url")
        ):
            raise ValueError("news Raw manifest identity conflict")
        manifest = old
        row["retrieved_at"] = datetime.fromisoformat(old["retrieved_at"])
    else:
        with TemporaryDirectory() as directory:
            local = Path(directory) / "manifest.json"
            local.write_text(json.dumps(manifest, ensure_ascii=False, sort_keys=True) + "\n")
            publisher.publish_file(
                local,
                final_key=prefix + "/manifest.json",
                run_id=run_id,
                media_type="application/json",
            )
    now = datetime.now(UTC)
    source = {
        "source_id": SOURCE,
        "source_version": VERSION,
        "provider": "Public news publishers",
        "dataset": "Son La flood news",
        "license_uri": None,
        "coverage_ref": "Son La",
        "refresh_sla_minutes": None,
        "valid_from": datetime(2026, 11, 16, tzinfo=UTC),
        "valid_to": None,
    }
    meta.register_source(source)
    batch = inventory.register_many(
        [
            SourceObjectRow(
                object_id=object_id,
                asset_id=asset,
                source_id=SOURCE,
                source_version=VERSION,
                source_type="news",
                product=SOURCE,
                object_uri=result.object_uri,
                manifest_uri="s3://" + manifest_key,
                media_type="application/octet-stream",
                size_bytes=result.size_bytes,
                checksum=result.checksum,
                source_uri=manifest["canonical_url"],
                retrieved_at=row["retrieved_at"],
                first_seen_at=row["retrieved_at"],
                ingest_run_id="news-raw-" + object_id,
            )
        ]
    )
    for dataset in load_dataset_registry(
        root / "config/shared/metadata.yaml", catalog_name=catalog.name
    ):
        if dataset["dataset_id"] == catalog.name + "." + TABLE:
            meta.register_dataset(dataset)
    target = tables.ensure_table(("bronze", "news_article_raw"))
    previous = tables.get_meta_row(("meta", "pipeline_runs"), {"pipeline_run_id": run_id})
    if previous and previous["status"] == "succeeded_with_warning":
        existing = target.scan(row_filter=EqualTo("object_id", object_id)).to_arrow().to_pylist()
        if any(r == row for r in existing):
            return {"status": "skipped", "object_id": object_id, "article_key": asset}
    audit = SparkAudit(meta)
    request = SparkAuditRequest(
        run_id,
        run_id,
        "flood_news_to_bronze",
        signature,
        digest([BRONZE_VERSION, policy.policy_id]),
        policy.policy_id,
        BRONZE_VERSION,
        (PinnedSnapshot("meta.source_objects", batch.snapshot_id),),
        (TABLE,),
        now,
        input_object_ids=(object_id,),
    )
    audit.start(request)
    try:
        if store.sha256(result.object_uri.removeprefix("s3://")) != record["raw_checksum"]:
            raise ValueError("published news Raw checksum mismatch")
        snapshot = tables.replace_object_rows(("bronze", "news_article_raw"), object_id, [row])
        target.refresh()
        findings = (
            QualityFinding("news_raw_integrity", "passed", "fatal", True, 0),
            QualityFinding("news_text_integrity", "passed", "fatal", True, 0),
            QualityFinding("news_independent_review_pending", "failed", "warning", True, 1),
        )
        audit.finalize_success(
            request,
            [PublishedSnapshot(TABLE, snapshot, 1, len(list(target.scan().plan_files())))],
            quality_rows=quality_rows(
                findings, pipeline_run_id=run_id, dataset_id=TABLE, checked_at=datetime.now(UTC)
            ),
        )
        return {
            "status": "succeeded_with_warning",
            "object_id": object_id,
            "article_key": asset,
            "snapshot_id": snapshot,
        }
    except Exception as error:
        try:
            audit.finalize_failure(request, "news_" + type(error).__name__.lower())
        except Exception as audit_error:  # noqa: BLE001 - preserve the original failure
            error.add_note(f"News Bronze failure audit also failed: {audit_error}")
        raise
