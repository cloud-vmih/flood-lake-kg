"""Submit the review-only Spark DQ case through the existing project gateway."""

import hashlib
import json
import os
from datetime import UTC, datetime

from flood_events_project_review import (
    _BUCKET,
    _CATALOG,
    _REPORT,
    _ROOT,
    require_isolated,
    review_catalog,
    rows,
)

from flashflood_data.core.lakehouse import LakehouseSettings
from flashflood_data.shared.metadata.service import MetaRecorder
from flashflood_data.shared.quality.policy import load_quality_policy
from flashflood_data.shared.spark.audit import SparkAudit, SparkAuditRequest
from flashflood_data.shared.spark.models import PinnedSnapshot, SparkApplicationRequest
from flashflood_data.shared.spark.submit import SparkGatewaySubmitter
from flashflood_data.storage.iceberg_tables import IcebergTableStore
from flashflood_data.storage.object_store import PyArrowS3ObjectStore


def main():
    require_isolated()
    settings = LakehouseSettings(_env_file=None, project_root=_ROOT)
    catalog = review_catalog(settings)
    store = PyArrowS3ObjectStore.from_settings(settings)
    table = catalog.load_table(("silver", "flood_event_mention"))
    snapshot = PinnedSnapshot("silver.flood_event_mention", table.current_snapshot().snapshot_id)
    before = snapshot.snapshot_id
    signature = hashlib.sha256(f"{_CATALOG}:{before}:quality-review-v1".encode()).hexdigest()
    run_id = "quality-" + signature
    request = SparkApplicationRequest(
        "quality-" + signature[:24],
        run_id,
        "flood_quality_review",
        "flood_events_quality_review",
        (snapshot,),
        signature,
        f"s3://{_BUCKET}/review-quality/{run_id}/result.json",
        ("catalog_name=" + _CATALOG, "staging_bucket=" + _BUCKET),
    )
    policy = load_quality_policy(_ROOT / "config/quality/silver_flood_events.yaml")
    audit = SparkAudit(MetaRecorder(IcebergTableStore(catalog)))
    audit_request = SparkAuditRequest(
        run_id,
        run_id,
        "flood_quality_review",
        signature,
        signature,
        policy.policy_id,
        "quality-review-v1",
        (snapshot,),
        ("quarantine.rejected_rows",),
        datetime.now(UTC),
    )
    audit.start(audit_request)
    result = SparkGatewaySubmitter(os.environ["FLASHFLOOD_SPARK_GATEWAY_URL"]).submit(request)
    if result.status != "succeeded":
        audit.finalize_failure(audit_request, result.error_code or "review_failed")
        detail = store.read(request.output_manifest_uri.removeprefix("s3://"))
        raise RuntimeError(str(result.error_code) + ": " + detail.decode())
    manifest = json.loads(store.read(request.output_manifest_uri.removeprefix("s3://")))
    assert manifest["application_id"] == request.application_id
    qualities = [
        {**r, "checked_at": datetime.fromisoformat(r["checked_at"])}
        for r in manifest["quality_rows"]
    ]
    audit.finalize_success(audit_request, result.published_snapshots, quality_rows=qualities)
    table.refresh()
    assert table.current_snapshot().snapshot_id == before
    rejected = rows(catalog, "quarantine.rejected_rows")
    assert len(rejected) == 1 and "mention_evidence_valid" in rejected[0]["rule_ids"]
    assert json.loads(rejected[0]["record_json"])["evidence_start"] == -1
    report = {
        "status": "passed",
        "catalog": _CATALOG,
        "accepted": 1,
        "rejected": 1,
        "input_snapshot_unchanged": True,
        "rejection_id": rejected[0]["rejection_id"],
        "rejection_rules": rejected[0]["rule_ids"],
        "audit_run": run_id,
    }
    (_REPORT.parent / "quality-review.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps(report), flush=True)


if __name__ == "__main__":
    main()
