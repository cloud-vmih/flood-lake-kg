"""Plan audited Crossing inputs and coordinate the three Spark stages."""

from __future__ import annotations

import json
import logging
import os
from dataclasses import replace
from datetime import UTC, datetime
from time import monotonic

from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.expressions import EqualTo

from flashflood_data.core.lakehouse import LakehouseSettings
from flashflood_data.core.paths import ProjectPaths
from flashflood_data.pipelines.silver_crossings.config import load_crossings_config
from flashflood_data.pipelines.silver_crossings.discovery import discover_crossing_inputs
from flashflood_data.pipelines.silver_crossings.models import OUTPUT
from flashflood_data.pipelines.silver_crossings.pipeline import (
    CONFIG_PATH,
    JOB_NAME,
    configuration_hash,
    digest,
    plan_crossings_build,
)
from flashflood_data.pipelines.silver_crossings.staging import (
    QUARANTINE,
    check_dataset,
    receipt_uri,
    stage_request,
    validate_receipt,
)
from flashflood_data.pipelines.study_area.routing import load_routing_aoi
from flashflood_data.shared.metadata.registry import load_dataset_registry
from flashflood_data.shared.metadata.service import MetaRecorder
from flashflood_data.shared.quality.policy import load_quality_policy
from flashflood_data.shared.spark.audit import SparkAudit, SparkAuditRequest
from flashflood_data.shared.spark.manifest import manifest_key
from flashflood_data.shared.spark.submit import SparkGatewaySubmitter
from flashflood_data.storage.iceberg import load_polaris_catalog
from flashflood_data.storage.iceberg_tables import IcebergTableStore
from flashflood_data.storage.object_store import PyArrowS3ObjectStore

logger = logging.getLogger(__name__)


class CrossingsRuntime:
    def __init__(
        self, catalog, store, submitter, config, policy, config_hash, registry, checkpoint,
        *, aoi_dir=None,
    ):
        self.catalog = catalog
        self.store = store
        self.submitter = submitter
        self.config = config
        self.policy = policy
        self.config_hash = config_hash
        self.registry = registry
        self.checkpoint = checkpoint
        self.aoi_dir = aoi_dir
        self.tables = IcebergTableStore(catalog)

    def _table(self, name):
        return self.catalog.load_table(tuple(name.split(".")))

    def _snapshot_exists(self, table, snapshot_id):
        try:
            return self._table(table).snapshot_by_id(snapshot_id) is not None
        except NoSuchTableError:
            return False

    def plan(self):
        bundle = discover_crossing_inputs(self.catalog, self.config)
        if bundle.routing_aoi_version is not None:
            load_routing_aoi(self.aoi_dir, version=bundle.routing_aoi_version)
        return plan_crossings_build(bundle, self.config, self.policy.policy_id, self.config_hash)

    def completed(self, plan):
        rows = (
            self._table("meta.pipeline_runs")
            .scan(
                selected_fields=("status", "metrics_json"),
                row_filter=EqualTo("pipeline_run_id", plan.pipeline_run_id),
            )
            .to_arrow()
            .to_pylist()
        )
        if len(rows) > 1:
            raise ValueError("Duplicate Meta run for Crossing build")
        if not rows or rows[0]["status"] not in {"succeeded", "succeeded_with_warning"}:
            return False
        metrics = json.loads(rows[0]["metrics_json"] or "{}")
        if metrics.get("build_signature") != plan.build_signature:
            raise ValueError("Crossing Meta run ID has another build signature")
        outcome = metrics.get("build_metadata", {}).get("outcome")
        expected_outputs = metrics.get("output_snapshots", {})
        if not (
            (outcome == "no_crossings" and not expected_outputs)
            or (outcome == "published" and set(expected_outputs) == {OUTPUT})
        ):
            raise ValueError("Crossing success has invalid output evidence")
        refs = (
            self._table("meta.table_snapshot_ref")
            .scan(
                selected_fields=("role", "table_name", "iceberg_snapshot_id"),
                row_filter=EqualTo("pipeline_run_id", plan.pipeline_run_id),
            )
            .to_arrow()
            .to_pylist()
        )
        pins = {
            (row["table_name"], row["iceberg_snapshot_id"])
            for row in refs
            if row["role"] == "input"
        }
        if pins != {(pin.table, pin.snapshot_id) for pin in plan.bundle.snapshots}:
            return False
        business = {
            (row["table_name"], row["iceberg_snapshot_id"])
            for row in refs
            if row["role"] == "output" and row["table_name"] == OUTPUT
        }
        return set(expected_outputs.items()) <= business and all(
            self._snapshot_exists(table, snapshot) for table, snapshot in expected_outputs.items()
        )

    def _read_dependency(self, plan, reference):
        stage = reference["stage"]
        uri = receipt_uri(plan, stage)
        if reference.get("uri") != uri:
            raise ValueError("Crossing stage receipt URI does not match the build")
        document = json.loads(self.store.read(manifest_key(uri)))
        validate_receipt(document, plan, stage)
        if reference.get("checksum") != digest(document):
            raise ValueError("Crossing stage receipt changed since its upstream task completed")
        return document

    def _prepare_outputs(self, meta):
        expected = {f"{self.catalog.name}.{table}" for table in (OUTPUT, QUARANTINE)}
        if {row["dataset_id"] for row in self.registry} != expected:
            raise ValueError("Crossing dataset registry is incomplete")
        for table in (OUTPUT, QUARANTINE):
            self.tables.ensure_table(tuple(table.split(".")))
        for row in self.registry:
            meta.register_dataset(row)

    def _submit(self, plan, stage, dependencies):
        uri = receipt_uri(plan, stage)
        key = manifest_key(uri)
        # A successful Spark commit can outlive the Airflow task that initiated it.
        if self.store.exists(key):
            document = json.loads(self.store.read(key))
            outputs = validate_receipt(document, plan, stage)
            try:
                for name, receipt in document["datasets"].items():
                    check_dataset(self.checkpoint, plan.build_signature, stage, name, receipt)
            except (ValueError, FileNotFoundError):
                logger.info("Crossing staging receipt is stale, rebuilding %s", stage)
            else:
                if all(self._snapshot_exists(item.table, item.snapshot_id) for item in outputs):
                    return document, outputs
        receipts = tuple(self._read_dependency(plan, ref) for ref in dependencies)
        request = stage_request(plan, stage, receipts)
        result = self.submitter.submit(request)
        if result.application_id != request.application_id:
            raise RuntimeError("Crossing Spark result has unexpected application ID")
        if result.output_manifest_uri is None:
            raise RuntimeError(result.error_code or "Crossing missing Spark receipt")
        if result.output_manifest_uri != request.output_manifest_uri:
            raise RuntimeError("Crossing Spark result has unexpected manifest URI")
        document = json.loads(self.store.read(key))
        outputs = validate_receipt(document, plan, stage)
        if result.status != document["status"] or result.published_snapshots != outputs:
            raise RuntimeError("Crossing receipt disagrees with Spark result")
        if not all(self._snapshot_exists(item.table, item.snapshot_id) for item in outputs):
            raise RuntimeError("Crossing output snapshot is unavailable")
        return document, outputs

    def execute(self, plan, stage, dependencies=(), *, orchestrator_run_id=None):
        if plan.config_hash != self.config_hash or plan.policy_id != self.policy.policy_id:
            raise ValueError("Crossing configuration changed since planning")
        if self.completed(plan):
            return {"stage": stage, "status": "skipped", "build_signature": plan.build_signature}
        if stage != "publish":
            document, _ = self._submit(plan, stage, dependencies)
            logger.info("Crossing stage=%s phase_seconds=%s", stage, document.get("phase_seconds"))
            return {
                "stage": stage,
                "status": document["status"],
                "uri": receipt_uri(plan, stage),
                "checksum": digest(document),
                "counts": {
                    name: receipt["row_count"] for name, receipt in document["datasets"].items()
                },
            }

        bundle = plan.bundle
        meta = MetaRecorder(self.tables)
        audit = SparkAudit(meta)
        request = SparkAuditRequest(
            pipeline_run_id=plan.pipeline_run_id,
            orchestrator_run_id=orchestrator_run_id,
            job_name=JOB_NAME,
            build_signature=plan.build_signature,
            config_hash=self.config_hash,
            policy_id=plan.policy_id,
            algorithm_version=plan.geometry_processing_version,
            input_snapshots=bundle.snapshots,
            required_outputs=(OUTPUT,),
            started_at=datetime.now(UTC),
            build_metadata={
                "road_version": bundle.road_version,
                "river_version": bundle.river_version,
                "basin_version": bundle.basin_version,
                "road_run_id": bundle.road_run_id,
                "river_run_id": bundle.river_run_id,
                **(
                    {"routing_aoi_version": bundle.routing_aoi_version}
                    if bundle.routing_aoi_version else {}
                ),
            },
        )
        audit.start(request)
        try:
            self._prepare_outputs(meta)
            document, outputs = self._submit(plan, stage, dependencies)
            outcome = document["outcome"]
            request = replace(
                request, build_metadata={**request.build_metadata, "outcome": outcome}
            )
            rows = tuple(
                {**row, "checked_at": datetime.fromisoformat(row["checked_at"])}
                for row in document["quality_rows"]
            )
            auxiliary = tuple(out for out in outputs if out.table == QUARANTINE)
            if outcome == "blocked":
                self._record_blocked(meta, request, rows, auxiliary)
                raise RuntimeError("crossing_quality_blocked")
            business = tuple(
                replace(out, row_count=document["metrics"]["crossing_rows"])
                for out in outputs
                if out.table == OUTPUT
            )
            audit_started = monotonic()
            audit.finalize_success(
                request,
                business,
                auxiliary_outputs=auxiliary,
                quality_rows=rows,
                no_output=outcome == "no_crossings",
            )
            logger.info(
                "Crossing stage=publish phase_seconds=%s audit_seconds=%.3f",
                document.get("phase_seconds"),
                monotonic() - audit_started,
            )
            return {
                "stage": stage,
                "status": document["status"],
                "outcome": outcome,
                "pipeline_run_id": plan.pipeline_run_id,
                "counts": document["metrics"],
                "outputs": document["outputs"],
            }
        except Exception as error:
            code = (
                "crossing_quality_blocked"
                if str(error) == "crossing_quality_blocked"
                else "crossing_runtime_" + type(error).__name__.lower()
            )
            try:
                audit.finalize_failure(request, code)
            except Exception as audit_error:  # noqa: BLE001 - preserve the original failure
                error.add_note(f"Crossing failure audit also failed: {type(audit_error).__name__}")
            raise

    @staticmethod
    def _record_blocked(meta, request, rows, auxiliary):
        meta.record_qualities(rows)
        now = datetime.now(UTC)
        refs = [(pin.table, pin.snapshot_id, "input") for pin in request.input_snapshots] + [
            (item.table, item.snapshot_id, "output") for item in auxiliary
        ]
        meta.record_snapshot_refs(
            tuple(
                {
                    "pipeline_run_id": request.pipeline_run_id,
                    "table_name": table,
                    "iceberg_snapshot_id": pin,
                    "role": role,
                    "quality_status": "failed",
                    "created_at": now,
                }
                for table, pin, role in refs
            )
        )
        if auxiliary:
            meta.record_lineages(
                tuple(
                    {
                        "pipeline_run_id": request.pipeline_run_id,
                        "input_object_id": None,
                        "input_table": pin.table,
                        "input_snapshot_id": pin.snapshot_id,
                        "output_table": item.table,
                        "output_snapshot_id": item.snapshot_id,
                        "transform_role": request.job_name,
                        "mapping_version": request.algorithm_version,
                        "created_at": now,
                    }
                    for pin in request.input_snapshots
                    for item in auxiliary
                )
            )


def build_crossings_runtime(root=None):
    paths = ProjectPaths.discover(root)
    settings = LakehouseSettings(_env_file=paths.root / ".env", project_root=paths.root)
    config = load_crossings_config(paths.root / CONFIG_PATH)
    policy_path = paths.root / config.quality_policy_path
    catalog = load_polaris_catalog(settings)
    ids = {f"{catalog.name}.{name}" for name in (OUTPUT, QUARANTINE)}
    registry = tuple(
        row
        for row in load_dataset_registry(
            paths.root / "config/shared/metadata.yaml", catalog_name=catalog.name
        )
        if row["dataset_id"] in ids
    )
    return CrossingsRuntime(
        catalog,
        PyArrowS3ObjectStore.from_settings(settings),
        SparkGatewaySubmitter(
            os.environ.get("FLASHFLOOD_SPARK_GATEWAY_URL", "http://spark-submit-gateway:8090")
        ),
        config,
        load_quality_policy(policy_path),
        configuration_hash(config, policy_path.read_bytes()),
        registry,
        settings.staging_root / "spark-checkpoints",
        aoi_dir=paths.harmonized / "aoi",
    )
