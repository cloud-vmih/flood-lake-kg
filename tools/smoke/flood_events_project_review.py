"""Integration on the project Compose services, using a separate review catalog.

Uses the existing project containers. All data mutations target a review catalog; main input snapshots are checked read-only.
"""

from __future__ import annotations

import base64
import csv
import hashlib
import json
import os
import re
import urllib.error
import urllib.request
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
from pyiceberg.expressions import EqualTo
from shapely import to_wkb
from shapely.geometry import box

from flashflood_data.core.lakehouse import LakehouseSettings
from flashflood_data.pipelines.flood_events.bronze import parse_events
from flashflood_data.pipelines.flood_events.config import gazetteer_identity
from flashflood_data.pipelines.flood_events.review import adoption_report, review_batch
from flashflood_data.pipelines.flood_events.runtime import FloodSilverRuntime
from flashflood_data.pipelines.flood_events.serialization import dumps
from flashflood_data.shared.metadata.service import MetaRecorder
from flashflood_data.shared.spark.staging import SparkStaging
from flashflood_data.shared.spark.submit import SparkGatewaySubmitter
from flashflood_data.storage.iceberg import load_polaris_catalog
from flashflood_data.storage.iceberg_schemas import table_schema
from flashflood_data.storage.iceberg_tables import IcebergTableStore
from flashflood_data.storage.object_store import PyArrowS3ObjectStore

_ROOT = Path("/opt/flashflood")
_REVIEW_ID = os.environ.get("FLOOD_REVIEW_ID", "project-integration-20261114")
_CATALOG = "flood_event_review_" + _REVIEW_ID.replace("-", "_")
_BUCKET = "flood-review-" + _REVIEW_ID.replace("_", "-")
_REPORT = _ROOT / "dataset/reviews/flood_events" / _REVIEW_ID / "stack-review.json"
_NOW = datetime(2026, 11, 13, tzinfo=UTC)


def require_isolated():
    if os.environ.get("FLOOD_EVENT_REVIEW") != "1" or not re.fullmatch(
        r"[a-z0-9_-]{1,40}", _REVIEW_ID
    ):
        raise RuntimeError("explicit FLOOD_EVENT_REVIEW=1 and a safe review ID are required")
    _REPORT.parent.mkdir(parents=True, exist_ok=True)


def review_catalog(settings):
    """Create only the named review catalog, using project credentials without printing them."""
    base = settings.polaris_uri.removesuffix("/api/catalog")
    client_id = settings.polaris_client_id.get_secret_value()
    secret = settings.polaris_client_secret.get_secret_value()
    request = urllib.request.Request(
        base + "/api/catalog/v1/oauth/tokens",
        data=b"grant_type=client_credentials&scope=PRINCIPAL_ROLE%3AALL",
    )
    request.add_header(
        "Authorization", "Basic " + base64.b64encode((client_id + ":" + secret).encode()).decode()
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        token = json.load(response)["access_token"]

    def management(path, method="GET", body=None):
        req = urllib.request.Request(
            base + "/api/management/v1/" + path,
            data=json.dumps(body).encode() if body is not None else None,
            method=method,
            headers={"Authorization": "Bearer " + token, "Content-Type": "application/json"},
        )
        try:
            with urllib.request.urlopen(req, timeout=30) as response:
                payload = response.read()
                return json.loads(payload) if payload else {}
        except urllib.error.HTTPError as error:
            payload = json.loads(error.read())
            detail = payload.get("error", {}).get("message", "Polaris management request rejected")
            raise ValueError(f"Polaris management HTTP {error.code}: {detail}") from None

    catalogs = management("catalogs")
    known = {c["name"]: c for c in catalogs.get("catalogs", [])}
    if _CATALOG in known:
        existing = load_polaris_catalog(settings.model_copy(update={"polaris_catalog": _CATALOG}))
        detail = management("catalogs/" + _CATALOG)
        properties = detail.get("catalog", detail).get("properties", {})
        expected = "s3://" + _BUCKET + "/"
        if properties.get("default-base-location") != expected:
            if existing.list_namespaces():
                raise ValueError(
                    "nonempty review catalog has a different layout; choose a new review ID"
                )
            management("catalogs/" + _CATALOG, "DELETE")
            del known[_CATALOG]
    if _CATALOG not in known:
        from urllib.parse import urlsplit

        from pyarrow import fs

        endpoint = urlsplit(settings.minio_endpoint)
        fs.S3FileSystem(
            access_key=settings.minio_access_key.get_secret_value(),
            secret_key=settings.minio_secret_key.get_secret_value(),
            region=settings.minio_region,
            scheme=endpoint.scheme,
            endpoint_override=endpoint.netloc,
            force_virtual_addressing=False,
            allow_bucket_creation=True,
        ).create_dir(_BUCKET)
        location = "s3://" + _BUCKET + "/"
        management(
            "catalogs",
            "POST",
            {
                "catalog": {
                    "name": _CATALOG,
                    "type": "INTERNAL",
                    "readOnly": False,
                    "properties": {"default-base-location": location},
                    "storageConfigInfo": {
                        "storageType": "S3",
                        "allowedLocations": ["s3://" + _BUCKET + "/"],
                        "endpoint": settings.minio_endpoint,
                        "endpointInternal": settings.minio_endpoint,
                        "pathStyleAccess": True,
                        "region": "us-east-1",
                    },
                }
            },
        )
    grants_path = f"catalogs/{_CATALOG}/catalog-roles/catalog_admin/grants"
    grants = management(grants_path)
    if not any(
        g.get("type") == "catalog" and g.get("privilege") == "CATALOG_MANAGE_CONTENT"
        for g in grants.get("grants", [])
    ):
        management(
            grants_path,
            "PUT",
            {"grant": {"type": "catalog", "privilege": "CATALOG_MANAGE_CONTENT"}},
        )
    return load_polaris_catalog(settings.model_copy(update={"polaris_catalog": _CATALOG}))


def input_snapshots(catalog):
    from pyiceberg.exceptions import NoSuchTableError

    result = {}
    for name in ("bronze.historical_event_raw", "bronze.admin_boundary_raw", "silver.dim_basin"):
        try:
            snapshot = catalog.load_table(tuple(name.split("."))).current_snapshot()
        except NoSuchTableError:
            snapshot = None
        result[name] = snapshot.snapshot_id if snapshot else None
    return result


def rows(catalog, name):
    table = catalog.load_table(tuple(name.split(".")))
    table.refresh()
    if table.current_snapshot() is None:
        return []
    return table.scan().to_arrow().to_pylist()


def current_events(catalog):
    return [r for r in rows(catalog, "silver.observed_flood_event") if r["is_current"]]


def inventory_row(object_id, source_id, payload, key, media_type="application/json"):
    return {
        "object_id": object_id,
        "asset_id": object_id,
        "source_id": source_id,
        "source_version": "2025-07-01" if source_id == "sonla_admin_2025" else "fixture-v1",
        "source_type": "fixture",
        "product": "flood-integration-review",
        "basin_level": None,
        "object_uri": "s3://raw/" + key,
        "manifest_uri": "s3://raw/" + key + ".manifest.json",
        "media_type": media_type,
        "size_bytes": len(payload),
        "checksum_algorithm": "sha256",
        "checksum": hashlib.sha256(payload).hexdigest(),
        "source_uri": "fixture://" + object_id,
        "provider_issued_at": None,
        "model_run_time": None,
        "valid_time": None,
        "available_at": None,
        "retrieved_at": _NOW,
        "first_seen_at": _NOW,
        "ingest_run_id": "review-seed",
        "status": "available",
        "selection_json": "{}",
        "provider_metadata_json": "{}",
    }


def register_input(catalog, store, *, object_id, source_id, payload, media_type="application/json"):
    key = "reviews/flood_events/" + _REVIEW_ID + "/" + object_id
    row = inventory_row(object_id, source_id, payload, key, media_type)
    with TemporaryDirectory() as directory:
        local = Path(directory) / "payload"
        local.write_bytes(payload)
        store.upload(local, "raw/" + key, {"content-type": media_type})
        local.write_text(dumps(row))
        store.upload(local, "raw/" + key + ".manifest.json", {"content-type": "application/json"})
    table = catalog.load_table(("meta", "source_objects"))
    existing = (
        table.scan(row_filter=EqualTo("object_id", object_id)).to_arrow().to_pylist()
        if table.current_snapshot()
        else []
    )
    if not existing:
        table.append(pa.Table.from_pylist([row], schema=table_schema(("meta", "source_objects"))))
    return row


def history_row(object_id, record, casualties=2, date="12/8/2026"):
    return {
        "object_id": object_id,
        "source_record_id": str(record),
        "source_document_id": None,
        "event_text": f"Lũ quét xảy ra tại xã A, làm {casualties} người chết.",
        "original_fields_json": json.dumps({"STT": record}, sort_keys=True),
        "source_valid_time": date,
        "ingest_run_id": "review-seed",
        "parser_version": "fixture-v1",
        "quality_status": "passed",
    }


def seed(catalog, tables, store):
    # The dedicated catalog is disposable; metadata-only drops make reruns start clean.
    for namespace in catalog.list_namespaces():
        for identifier in catalog.list_tables(namespace):
            catalog.drop_table(identifier)
    for name in (
        "meta.source_objects",
        "bronze.historical_event_raw",
        "bronze.admin_boundary_raw",
        "silver.dim_basin",
    ):
        tables.ensure_table(tuple(name.split(".")))
    raw = [history_row("fixture-history", 1), history_row("fixture-history", 2)]
    register_input(
        catalog,
        store,
        object_id="fixture-history",
        source_id="fixture_history",
        payload=dumps(raw).encode(),
    )
    tables.replace_object_rows(("bronze", "historical_event_raw"), "fixture-history", raw)
    geometry = to_wkb(box(0, 0, 2, 1))
    admin = {
        "object_id": "fixture-admin",
        "source_feature_id": "a",
        "source_id": "sonla_admin_2025",
        "source_fields_json": '{"name":"xã A"}',
        "geometry_wkb": geometry,
        "crs": "EPSG:4326",
        "bbox_wgs84": [0.0, 0.0, 2.0, 1.0],
        "ingest_run_id": "review-seed",
        "parser_version": "fixture-v1",
        "quality_status": "passed",
    }
    register_input(
        catalog,
        store,
        object_id="fixture-admin",
        source_id="sonla_admin_2025",
        payload=dumps(admin).encode(),
    )
    tables.replace_object_rows(("bronze", "admin_boundary_raw"), "fixture-admin", [admin])
    basins = []
    for index in (0, 1):
        geom = to_wkb(box(index, 0, index + 1, 1))
        row = {f.name: None for f in table_schema(("silver", "dim_basin"))}
        row.update(
            basin_id=str(index),
            basin_version="fixture-basin-v1",
            hydrobasins_level=12,
            geometry_wkb=geom,
            bbox_wgs84=[float(index), 0.0, float(index + 1), 1.0],
            crs="EPSG:4326",
            geometry_hash=hashlib.sha256(geom).hexdigest(),
            basin_area_km2=12308.0,
            upstream_area_km2=12308.0,
            valid_from=_NOW,
            hydrobasins_object_id="fixture-basin",
            basinatlas_object_id="fixture-atlas",
            quality_status="passed",
        )
        basins.append(row)
    catalog.load_table(("silver", "dim_basin")).append(
        pa.Table.from_pylist(basins, schema=table_schema(("silver", "dim_basin")))
    )
    return raw


def execute(runtime, pipeline, label):
    plan = runtime.plan(pipeline)
    print("RUN", label, plan["action"], flush=True)
    result = runtime.execute(plan, orchestrator_run_id="review-" + label)
    if result["status"] not in {"succeeded", "skipped"}:
        raise AssertionError(result)
    print("PASS", label, flush=True)
    return plan, result


def run():
    require_isolated()
    settings = LakehouseSettings(_env_file=None, project_root=_ROOT)
    main_catalog = load_polaris_catalog(settings)
    before = input_snapshots(main_catalog)
    catalog = review_catalog(settings)
    tables = IcebergTableStore(catalog)
    store = PyArrowS3ObjectStore.from_settings(settings)
    report = {"mode": "project-services-review-catalog", "production_modified": False, "checks": []}
    if os.environ.get("FLOOD_REVIEW_RESUME") == "1":
        existing_rows = rows(catalog, "bronze.historical_event_raw")
        if len(existing_rows) != 2 or {r["object_id"] for r in existing_rows} != {
            "fixture-history"
        }:
            raise ValueError("resume is only allowed before the fixture revision phase")
    else:
        seed(catalog, tables, store)
    runtime = FloodSilverRuntime(
        catalog=catalog,
        object_store=store,
        submitter=SparkGatewaySubmitter(os.environ["FLASHFLOOD_SPARK_GATEWAY_URL"]),
        root=_ROOT,
        meta=MetaRecorder(tables),
        table_store=tables,
        staging_bucket=_BUCKET,
    )
    execute(runtime, "flood_event_mentions", "initial-mentions")
    execute(runtime, "silver_flood_events", "initial-events")
    assert len(rows(catalog, "silver.source_document")) == 2
    assert len(rows(catalog, "silver.flood_event_mention")) == 2
    first = current_events(catalog)
    assert len(first) == 1 and first[0]["event_revision"] == 1 and first[0]["casualties"] == 2
    assert len(rows(catalog, "silver.event_evidence")) == 2
    links = rows(catalog, "silver.event_basin")
    assert len(links) == 2 and all(r["affected_area_km2"] is None for r in links)
    report["checks"].append("real-stack documents/mentions/event/evidence/basin publication")
    assert execute(runtime, "flood_event_mentions", "mentions-no-op")[1]["status"] == "skipped"
    assert execute(runtime, "silver_flood_events", "events-no-op")[1]["status"] == "skipped"
    report["checks"].append("no-op rerun skips both applications")
    # Confirm the completed immutable staging artifacts remain readable.
    first_mention_plan = runtime.plan("flood_event_mentions")
    shared = SparkStaging(store, bucket=_BUCKET)
    completed = shared.load_completed(
        "flood_event_mentions", first_mention_plan["pipeline_run_id"], "documents"
    )
    assert completed and completed.datasets
    report["staged_file_count"] = len(completed.datasets)
    report["checks"].append("S3 staging files, checksums and _SUCCESS are readable")
    # A late audit failure is injected AFTER Spark has really committed its outputs.
    changed = [history_row("fixture-history-v2", 1, 3), history_row("fixture-history-v2", 2, 3)]
    register_input(
        catalog,
        store,
        object_id="fixture-history-v2",
        source_id="fixture_history",
        payload=dumps(changed).encode(),
    )
    # Same retrieval time: explicit object ID tie-break picks v2 after the old ID.
    tables.replace_object_rows(("bronze", "historical_event_raw"), "fixture-history-v2", changed)
    execute(runtime, "flood_event_mentions", "revised-mentions")
    plan = runtime.plan("silver_flood_events")
    original = runtime.meta.record_qualities
    failure = {"pending": True}

    def fail_after_commit(records):
        if failure["pending"]:
            failure["pending"] = False
            raise OSError("injected post-commit audit crash")
        return original(records)

    runtime.meta.record_qualities = fail_after_commit
    try:
        runtime.execute(plan, orchestrator_run_id="review-injected-audit-failure")
    except OSError:
        pass
    else:
        raise AssertionError("audit failure injection did not run")
    runtime.meta.record_qualities = original
    committed = current_events(catalog)
    assert (
        len(committed) == 1
        and committed[0]["event_revision"] == 2
        and committed[0]["casualties"] == 3
    )
    assert runtime.plan("silver_flood_events")["action"] == "repair"
    runtime.execute(plan, orchestrator_run_id="review-repair-audit")
    repaired = current_events(catalog)
    assert [(e["flood_event_id"], e["event_revision"]) for e in repaired] == [
        (e["flood_event_id"], e["event_revision"]) for e in committed
    ]
    assert repaired[0]["flood_event_id"] == first[0]["flood_event_id"]
    report["checks"].append(
        "fact revision increments exactly once; real post-commit audit failure repairs without duplicates"
    )
    references = rows(catalog, "meta.table_snapshot_ref")
    quality = rows(catalog, "meta.quality_results")
    lineage = rows(catalog, "meta.lineage_edges")
    assert references and quality and lineage
    assert runtime.plan("silver_flood_events")["action"] == "skip"
    report.update(
        event_id=repaired[0]["flood_event_id"],
        event_revision=2,
        audit_counts={
            "snapshot_refs": len(references),
            "quality_results": len(quality),
            "lineage_edges": len(lineage),
        },
    )
    # Real workbook preflight: enter Raw+Bronze ONLY in the review catalog.
    workbook = _ROOT / "dataset/Lu_Son_La_2020_2026.xlsx"
    real_bytes = workbook.read_bytes()
    real_object = "real-history-" + hashlib.sha256(real_bytes).hexdigest()[:24]
    registered = register_input(
        catalog,
        store,
        object_id=real_object,
        source_id="historical_flood_evidence_2020_2026",
        payload=real_bytes,
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    )
    with TemporaryDirectory() as directory:
        downloaded = Path(directory) / "historical.xlsx"
        store.download(registered["object_uri"].removeprefix("s3://"), downloaded)
        assert hashlib.sha256(downloaded.read_bytes()).hexdigest() == registered["checksum"]
        actual = parse_events(
            downloaded,
            object_id=real_object,
            run_id="review-historical-preflight",
            parser_version="historical-v1",
        )
    snapshot = tables.replace_object_rows(("bronze", "historical_event_raw"), real_object, actual)
    repeat = tables.replace_object_rows(("bronze", "historical_event_raw"), real_object, actual)
    assert snapshot == repeat and len(actual) == 32
    inventory = rows(catalog, "meta.source_objects")
    preview = review_batch(historical_rows=actual, source_objects=inventory)
    adoption = adoption_report(preview)
    (_REPORT.parent / "historical-adoption.json").write_text(
        dumps(
            {
                "mode": "isolated-preflight",
                "bronze_snapshot_id": snapshot,
                "record_count": len(actual),
                "records": adoption,
            }
        )
        + "\n"
    )
    report["historical_preflight"] = {
        "records": len(actual),
        "documents": len(preview["documents"]),
        "mentions": len(preview["mentions"]),
        "needs_review": len(preview["needs_review"]),
        "bronze_retry_snapshot_unchanged": snapshot == repeat,
        "automatic_events": len(preview["events"]),
    }
    report["checks"].append(
        "real 32-record workbook preserved through isolated Raw/Bronze; no blind production adoption"
    )
    after = input_snapshots(main_catalog)
    assert before == after, "main project input snapshots changed during review"
    report.update(
        catalog=_CATALOG,
        input_snapshots_before=before,
        input_snapshots_after=after,
        main_inputs_unchanged=True,
    )
    report["status"] = "passed"
    _REPORT.write_text(dumps(report) + "\n")
    print(dumps(report), flush=True)


def real_silver_preflight():
    """Read the registered workbook through real Spark, preserving review decisions."""
    require_isolated()
    settings = LakehouseSettings(_env_file=None, project_root=_ROOT)
    catalog = review_catalog(settings)
    main_catalog = load_polaris_catalog(settings)
    before = input_snapshots(main_catalog)
    real_rows = [
        r
        for r in rows(catalog, "bronze.historical_event_raw")
        if r["object_id"].startswith("real-history-")
    ]
    if len(real_rows) != 32:
        raise ValueError("register the 32-record real workbook in the review catalog first")
    previous = [(r["flood_event_id"], r["event_revision"]) for r in current_events(catalog)]
    tables = IcebergTableStore(catalog)
    runtime = FloodSilverRuntime(
        catalog=catalog,
        object_store=PyArrowS3ObjectStore.from_settings(settings),
        submitter=SparkGatewaySubmitter(os.environ["FLASHFLOOD_SPARK_GATEWAY_URL"]),
        root=_ROOT,
        meta=MetaRecorder(tables),
        table_store=tables,
        staging_bucket=_BUCKET,
    )
    mention_plan, _ = execute(runtime, "flood_event_mentions", "real-workbook-mentions")
    admin_snapshot_id = next(
        s["snapshot_id"]
        for s in mention_plan["snapshots"]
        if s["table"] == runtime.mentions.admin_input_table
    )
    documents = [
        r
        for r in rows(catalog, "silver.source_document")
        if r["object_id"].startswith("real-history-") and r["is_current"]
    ]
    identities = {(r["document_id"], r["document_version"]) for r in documents}
    mentions = [
        r
        for r in rows(catalog, "silver.flood_event_mention")
        if (r["document_id"], r["document_version"]) in identities
        and r["extractor_version"] == runtime.mentions.extractor_version
        and r["gazetteer_version"] == gazetteer_identity(runtime.mentions)
        and r["admin_snapshot_id"] == admin_snapshot_id
    ]
    assert len(documents) == 32 and len(mentions) == 30
    assert all(r["review_status"] == "needs_review" for r in mentions)
    execute(runtime, "silver_flood_events", "real-workbook-events")
    after_events = [(r["flood_event_id"], r["event_revision"]) for r in current_events(catalog)]
    assert sorted(previous) == sorted(after_events)
    assert (
        execute(runtime, "flood_event_mentions", "real-workbook-mentions-no-op")[1]["status"]
        == "skipped"
    )
    assert (
        execute(runtime, "silver_flood_events", "real-workbook-events-no-op")[1]["status"]
        == "skipped"
    )
    assert before == input_snapshots(main_catalog)
    adoption = adoption_report(
        {
            "documents": documents,
            "mentions": mentions,
            "evidence": rows(catalog, "silver.event_evidence"),
            "basin_links": rows(catalog, "silver.event_basin"),
        }
    )
    (_REPORT.parent / "historical-adoption.json").write_text(
        dumps(
            {
                "mode": "spark-review",
                "extractor_version": runtime.mentions.extractor_version,
                "bronze_snapshot_id": catalog.load_table(("bronze", "historical_event_raw"))
                .current_snapshot()
                .snapshot_id,
                "record_count": len(real_rows),
                "records": adoption,
            }
        )
        + "\n"
    )
    originals = {r["source_record_id"]: json.loads(r["original_fields_json"]) for r in real_rows}
    with (_REPORT.parent / "historical-review.csv").open(
        "w", encoding="utf-8-sig", newline=""
    ) as stream:
        writer = csv.DictWriter(
            stream,
            fieldnames=[
                "source_record_id",
                "document_id",
                "date",
                "place",
                "description",
                "mention_count",
                "status",
            ],
        )
        writer.writeheader()
        for record in adoption:
            fields = originals[record["source_record_id"]]
            writer.writerow(
                {
                    "source_record_id": record["source_record_id"],
                    "document_id": record["document_id"],
                    "date": fields.get("Ngày xảy ra"),
                    "place": fields.get("Xã/Địa điểm cụ thể"),
                    "description": fields.get("Mô tả ngắn"),
                    "mention_count": len(record["mention_ids"]),
                    "status": record["status"],
                }
            )
    report = {
        "status": "passed",
        "catalog": _CATALOG,
        "records": 32,
        "documents": len(documents),
        "mentions": len(mentions),
        "needs_review": len(mentions),
        "automatic_new_events": 0,
        "existing_events_unchanged": True,
        "main_inputs_unchanged": True,
        "rerun_skipped": True,
        "extractor_version": runtime.mentions.extractor_version,
    }
    (_REPORT.parent / "historical-spark-review.json").write_text(dumps(report) + "\n")
    print(dumps(report), flush=True)


if __name__ == "__main__":
    try:
        if os.environ.get("FLOOD_REVIEW_REAL_ONLY") == "1":
            real_silver_preflight()
        else:
            run()
    except Exception as error:
        failure_report = (
            _REPORT.parent / "historical-spark-review.json"
            if os.environ.get("FLOOD_REVIEW_REAL_ONLY") == "1"
            else _REPORT
        )
        failure_report.write_text(
            dumps({"status": "failed", "error_type": type(error).__name__, "message": str(error)})
            + "\n"
        )
        raise
