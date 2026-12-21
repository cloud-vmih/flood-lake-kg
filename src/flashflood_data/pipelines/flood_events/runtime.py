"""Airflow-side pinning, shared Spark submission and repairable Meta audit."""

from __future__ import annotations

import hashlib
import json
import os
from dataclasses import asdict
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit

from flashflood_data.pipelines.flood_events.config import (
    flood_config_hash,
    load_event_config,
    load_mention_config,
)
from flashflood_data.pipelines.flood_events.models import EVENT_TABLE_KEYS
from flashflood_data.shared.flood_review import load_reviews, review_batch, review_directory
from flashflood_data.shared.quality.policy import load_quality_policy
from flashflood_data.shared.spark.audit import SparkAudit, SparkAuditRequest
from flashflood_data.shared.spark.models import (
    BuildSignature,
    PinnedSnapshot,
    SparkApplicationRequest,
)

_UTC = timezone.utc  # noqa: UP017 - shared Spark compatibility
_OUTPUTS = {
    "flood_event_mentions": ("silver.source_document", "silver.flood_event_mention"),
    "silver_flood_events": (
        "silver.observed_flood_event",
        "silver.event_evidence",
        "silver.event_basin",
    ),
}


def algorithm_version(pipeline, catalog_name, staging_bucket):
    version = "flood-events-v2" if pipeline == "silver_flood_events" else "flood-v1"
    return f"{version}:{catalog_name}:{staging_bucket}"


def _manifest_key(uri):
    parsed = urlsplit(uri)
    if parsed.scheme != "s3" or not parsed.netloc or not parsed.path.strip("/"):
        raise ValueError("Flood manifest must be an S3 object URI")
    return parsed.netloc + "/" + parsed.path.strip("/")


def application_request(plan, orchestrator_run_id):
    pipeline = plan["pipeline"]
    if pipeline not in _OUTPUTS or plan["action"] not in {"build", "repair"}:
        raise ValueError("invalid Flood execution plan")
    expected_run = "flood-" + plan["build_signature"]
    if plan["pipeline_run_id"] != expected_run:
        raise ValueError("Flood run identity does not match signature")
    application_id = (
        "flood-" + hashlib.sha256((orchestrator_run_id + expected_run).encode()).hexdigest()[:24]
    )
    return SparkApplicationRequest(
        application_id,
        expected_run,
        pipeline,
        "flashflood_data.pipelines.flood_events.spark_job",
        tuple(PinnedSnapshot(**s) for s in plan["snapshots"]),
        plan["build_signature"],
        f"s3://{plan.get('staging_bucket', 'warehouse')}/silver/{pipeline}/{expected_run}/result.json",
        (
            "config_hash=" + plan["config_hash"],
            *(("review_batch=" + plan["review_batch"],) if plan.get("review_batch") else ()),
            *(("staging_bucket=" + plan["staging_bucket"],) if "staging_bucket" in plan else ()),
            *(("catalog_name=" + plan["catalog_name"],) if "catalog_name" in plan else ()),
        ),
    )


def validate_result(request, result, manifest):
    if result.application_id != request.application_id or result.status != "succeeded":
        raise ValueError("invalid successful Flood result identity")
    if result.output_manifest_uri != request.output_manifest_uri:
        raise ValueError("Flood result manifest URI mismatch")
    if (
        manifest.get("application_id"),
        manifest.get("pipeline_run_id"),
        manifest.get("build_signature"),
    ) != (request.application_id, request.pipeline_run_id, request.build_signature):
        raise ValueError("Flood manifest identity mismatch")
    outputs = manifest.get("outputs")
    if not isinstance(outputs, list) or outputs != [asdict(o) for o in result.published_snapshots]:
        raise ValueError("Flood manifest output evidence mismatch")
    names = [o.table for o in result.published_snapshots]
    required = set(_OUTPUTS[request.pipeline])
    if (
        len(names) != len(set(names))
        or set(names) - required - {"quarantine.rejected_rows"}
        or required - set(names)
    ):
        raise ValueError("Flood result output tables mismatch")
    if not isinstance(manifest.get("quality_rows"), list) or not manifest["quality_rows"]:
        raise ValueError("Flood result requires quality evidence")


class FloodSilverRuntime:
    def __init__(
        self,
        *,
        catalog,
        object_store,
        submitter,
        root,
        meta,
        table_store,
        staging_bucket="warehouse",
    ):
        import re

        if not re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", staging_bucket):
            raise ValueError("invalid staging bucket")
        self.staging_bucket = staging_bucket
        self.catalog, self.object_store, self.submitter = catalog, object_store, submitter
        self.root, self.meta, self.table_store = Path(root), meta, table_store
        self.mentions = load_mention_config(
            self.root / "config/pipelines/flood_events/mentions.yaml"
        )
        self.events = load_event_config(self.root / "config/pipelines/flood_events/events.yaml")

    def _pin(self, name, *, allow_empty=False):
        table = self.catalog.load_table(tuple(name.split(".")))
        table.refresh()
        snapshot = table.current_snapshot()
        if snapshot is None and allow_empty:
            return None
        if snapshot is None:
            raise ValueError(f"upstream has no snapshot: {name}")
        return PinnedSnapshot(name, int(snapshot.snapshot_id))

    def _completed_mention_inputs(self, reviews=None):
        """Consume one audited publication, never a live half-published table pair."""
        from pyiceberg.expressions import EqualTo

        table = self.table_store.ensure_table(("meta", "pipeline_runs"))
        expected_config = flood_config_hash(
            self.mentions, self.events, self.root, "flood_event_mentions", reviews=reviews
        )
        runs = [
            row
            for row in table.scan(row_filter=EqualTo("job_name", "flood_event_mentions"))
            .to_arrow()
            .to_pylist()
            if row["status"] in {"succeeded", "succeeded_with_warning"}
            and row["config_hash"] == expected_config
        ]
        if not runs:
            raise ValueError(
                "run flood_event_mentions successfully with the active config before events"
            )
        selected = max(
            runs, key=lambda row: (str(row.get("finished_at") or ""), row["pipeline_run_id"])
        )
        outputs = json.loads(selected["metrics_json"])["output_snapshots"]
        refs = (
            self.table_store.ensure_table(("meta", "table_snapshot_ref"))
            .scan(row_filter=EqualTo("pipeline_run_id", selected["pipeline_run_id"]))
            .to_arrow()
            .to_pylist()
        )
        admin = [
            r
            for r in refs
            if r["role"] == "input" and r["table_name"] == self.mentions.admin_input_table
        ]
        if len(admin) != 1:
            raise ValueError("completed mention build has no unique pinned admin snapshot")
        pins = [PinnedSnapshot(t, int(outputs[t])) for t in _OUTPUTS["flood_event_mentions"]]
        pins.append(
            PinnedSnapshot(self.mentions.admin_input_table, int(admin[0]["iceberg_snapshot_id"]))
        )
        for pin in pins:
            if (
                self.catalog.load_table(tuple(pin.table.split("."))).snapshot_by_id(pin.snapshot_id)
                is None
            ):
                raise ValueError("completed mention input snapshot expired; rebuild upstream")
        return pins

    def plan(self, pipeline, *, batch=None):
        if pipeline not in _OUTPUTS:
            raise ValueError("unsupported Flood pipeline")
        reviews = load_reviews(review_directory(self.root), batch=batch)
        pins = []
        if pipeline == "flood_event_mentions":
            from pyiceberg.exceptions import NoSuchTableError

            for table in self.mentions.input_tables:
                try:
                    pinned = self._pin(table, allow_empty=True)
                    if pinned is not None:
                        pins.append(pinned)
                except NoSuchTableError:
                    continue
            if not pins:
                raise ValueError(
                    "Flood Bronze prerequisite missing; configure at least one available source"
                )
            pins.extend(
                self._pin(t) for t in ("meta.source_objects", self.mentions.admin_input_table)
            )
            config = self.mentions
        else:
            pins = self._completed_mention_inputs(reviews) + [self._pin("silver.dim_basin")]
            config = self.events
        pins = tuple(sorted(pins))
        policy = load_quality_policy(self.root / config.quality_policy_path)
        config_hash = flood_config_hash(
            self.mentions, self.events, self.root, pipeline, reviews=reviews
        )
        signature = BuildSignature.create(
            snapshots=pins,
            config_hash=config_hash,
            policy_id=policy.policy_id,
            algorithm_version=algorithm_version(pipeline, self.catalog.name, self.staging_bucket),
            contract_version=config.contract_version,
        ).value
        action = "build"
        from pyiceberg.expressions import EqualTo

        runs = self.table_store.ensure_table(("meta", "pipeline_runs"))
        for row in runs.scan(row_filter=EqualTo("job_name", pipeline)).to_arrow().to_pylist():
            metrics = json.loads(row.get("metrics_json") or "{}")
            if metrics.get("build_signature") != signature:
                continue
            action = "repair"
            if row["status"] in {"succeeded", "succeeded_with_warning"}:
                expected = metrics.get("output_snapshots", {})
                try:
                    actual = {t: self._pin(t).snapshot_id for t in _OUTPUTS[pipeline]}
                except Exception:  # noqa: BLE001 - missing output means rebuild, not a false skip
                    actual = {}
                if actual and all(expected.get(t) == sid for t, sid in actual.items()):
                    action = "skip"
        return {
            "pipeline": pipeline,
            "review_batch": review_batch(reviews),
            "catalog_name": self.catalog.name,
            "staging_bucket": self.staging_bucket,
            "snapshots": [asdict(p) for p in pins],
            "build_signature": signature,
            "pipeline_run_id": "flood-" + signature,
            "config_hash": config_hash,
            "policy_id": policy.policy_id,
            "action": action,
        }

    def execute(self, plan, *, orchestrator_run_id):
        pipeline = plan["pipeline"]
        if (
            plan.get("catalog_name", self.catalog.name) != self.catalog.name
            or plan.get("staging_bucket", self.staging_bucket) != self.staging_bucket
        ):
            raise ValueError("Flood plan targets a different catalog")
        # Revalidate the full signature so mutable XCom cannot change the pinned plan.
        config = self.mentions if pipeline == "flood_event_mentions" else self.events
        policy = load_quality_policy(self.root / config.quality_policy_path)
        snapshots = tuple(PinnedSnapshot(**s) for s in plan["snapshots"])
        signature = BuildSignature.create(
            snapshots=snapshots,
            config_hash=plan["config_hash"],
            policy_id=policy.policy_id,
            algorithm_version=algorithm_version(pipeline, self.catalog.name, self.staging_bucket),
            contract_version=config.contract_version,
        ).value
        if signature != plan["build_signature"] or plan["config_hash"] != flood_config_hash(
            self.mentions,
            self.events,
            self.root,
            pipeline,
            reviews=load_reviews(review_directory(self.root), batch=plan.get("review_batch")),
        ):
            raise ValueError("Flood plan changed after pinning")
        if plan["action"] == "skip":
            return {"status": "skipped", "build_signature": signature}
        request = application_request(plan, orchestrator_run_id)
        from flashflood_data.shared.metadata.registry import load_dataset_registry

        required = {"silver." + name for name in EVENT_TABLE_KEYS} | {"quarantine.rejected_rows"}
        for name in sorted(required):
            self.table_store.ensure_table(tuple(name.split(".")))
        for row in load_dataset_registry(
            self.root / "config/shared/metadata.yaml", catalog_name=self.catalog.name
        ):
            if row["dataset_id"].removeprefix(self.catalog.name + ".") in required:
                self.meta.register_dataset(row)
        audit = SparkAudit(self.meta)
        audit_request = SparkAuditRequest(
            request.pipeline_run_id,
            orchestrator_run_id,
            pipeline,
            signature,
            plan["config_hash"],
            policy.policy_id,
            algorithm_version(pipeline, self.catalog.name, self.staging_bucket),
            snapshots,
            _OUTPUTS[pipeline],
            datetime.now(_UTC),
        )
        audit.start(audit_request)
        try:
            result = self.submitter.submit(request)
            if result.status != "succeeded":
                message = result.error_code or "Flood Spark application failed"
                try:
                    detail = json.loads(
                        self.object_store.read(_manifest_key(request.output_manifest_uri))
                    )
                    if isinstance(detail, dict) and (
                        detail.get("application_id"),
                        detail.get("pipeline_run_id"),
                        detail.get("build_signature"),
                        detail.get("status"),
                    ) == (
                        request.application_id,
                        request.pipeline_run_id,
                        request.build_signature,
                        "failed",
                    ):
                        message += ": " + str(detail.get("error_message", ""))
                except (OSError, ValueError, KeyError):
                    pass
                raise RuntimeError(message)
            manifest = json.loads(
                self.object_store.read(_manifest_key(request.output_manifest_uri))
            )
            validate_result(request, result, manifest)
            qualities = [
                {**r, "checked_at": datetime.fromisoformat(r["checked_at"])}
                for r in manifest["quality_rows"]
            ]
            audit.finalize_success(
                audit_request,
                [o for o in result.published_snapshots if o.table in _OUTPUTS[pipeline]],
                auxiliary_outputs=[
                    o for o in result.published_snapshots if o.table == "quarantine.rejected_rows"
                ],
                quality_rows=qualities,
            )
            return json.loads(result.to_json())
        except Exception as error:
            try:
                audit.finalize_failure(audit_request, "flood_" + type(error).__name__.lower())
            except Exception as audit_error:  # noqa: BLE001 - preserve original operational failure
                error.add_note(f"Flood failure audit also failed: {audit_error}")
            raise


def build_flood_silver_runtime(root=None):
    from flashflood_data.core.lakehouse import LakehouseSettings
    from flashflood_data.core.paths import ProjectPaths
    from flashflood_data.shared.metadata.service import MetaRecorder
    from flashflood_data.shared.spark.submit import SparkGatewaySubmitter
    from flashflood_data.storage.iceberg import load_polaris_catalog
    from flashflood_data.storage.iceberg_tables import IcebergTableStore
    from flashflood_data.storage.object_store import PyArrowS3ObjectStore

    paths = ProjectPaths.discover(root)
    settings = LakehouseSettings(_env_file=paths.root / ".env", project_root=paths.root)
    catalog = load_polaris_catalog(settings)
    tables = IcebergTableStore(catalog)
    return FloodSilverRuntime(
        catalog=catalog,
        table_store=tables,
        root=paths.root,
        meta=MetaRecorder(tables),
        object_store=PyArrowS3ObjectStore.from_settings(settings),
        submitter=SparkGatewaySubmitter(
            os.environ.get("FLASHFLOOD_SPARK_GATEWAY_URL", "http://spark-submit-gateway:8090")
        ),
    )
