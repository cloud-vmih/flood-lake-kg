"""Airflow-side snapshot planning, Spark submission, and Meta audit for facilities."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import time
from contextlib import contextmanager
from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from pyiceberg.expressions import EqualTo, In

from flashflood_data.core.lakehouse import LakehouseSettings
from flashflood_data.core.paths import ProjectPaths
from flashflood_data.pipelines.silver_facilities.config import (
    FacilitiesConfig,
    load_facilities_config,
)
from flashflood_data.pipelines.silver_facilities.pipeline import (
    INPUT_TABLES,
    OUTPUT_TABLES,
    FacilitiesExecutionPlan,
    build_facilities_execution_plan,
    select_current_osm_object,
)
from flashflood_data.shared.metadata.registry import load_dataset_registry
from flashflood_data.shared.metadata.service import MetaRecorder
from flashflood_data.shared.quality.policy import QualityPolicy, load_quality_policy
from flashflood_data.shared.spark.audit import SparkAudit, SparkAuditRequest
from flashflood_data.shared.spark.models import (
    PinnedSnapshot,
    SparkApplicationRequest,
    SparkApplicationResult,
)
from flashflood_data.shared.spark.snapshots import BuildRecord
from flashflood_data.shared.spark.submit import SparkGatewaySubmitter
from flashflood_data.storage.iceberg import load_polaris_catalog
from flashflood_data.storage.iceberg_tables import IcebergTableStore
from flashflood_data.storage.object_store import ObjectStore, PyArrowS3ObjectStore

_UTC = timezone.utc  # noqa: UP017 - shared code also runs in the Python 3.10 Spark image
_JOB_NAME = "silver_facilities"
_AUXILIARY_OUTPUTS = {"quarantine.rejected_rows"}
_LOGGER = logging.getLogger(__name__)


@contextmanager
def _timed_audit_phase(name: str):
    started = time.perf_counter()
    try:
        yield
    finally:
        _LOGGER.info(
            "facilities_phase_timing phase=%s elapsed_seconds=%.3f",
            name,
            time.perf_counter() - started,
        )


def _distinct_bronze_object_ids(batches: Any) -> tuple[str, ...]:
    object_ids: set[str] = set()
    for batch in batches:
        for value in batch["object_id"].to_pylist():
            if not isinstance(value, str) or not value:
                raise TypeError("OSM Bronze object_id values must be non-empty strings")
            object_ids.add(value)
    return tuple(sorted(object_ids))


def _manifest_key(uri: str) -> str:
    parsed = urlsplit(uri)
    if parsed.scheme != "s3" or not parsed.netloc or not parsed.path.strip("/"):
        raise ValueError("facilities output manifest must use s3://bucket/key")
    return f"{parsed.netloc}/{parsed.path.strip('/')}"


def _application_id(orchestrator_run_id: str, signature: str) -> str:
    digest = hashlib.sha256(f"{orchestrator_run_id}\u001f{signature}".encode()).hexdigest()[:20]
    return f"silver-facilities-{digest}"


def facilities_application_request(
    plan: FacilitiesExecutionPlan,
    *,
    orchestrator_run_id: str,
) -> SparkApplicationRequest:
    if plan.action == "skip":
        raise ValueError("a skipped facilities plan has no Spark application")
    return SparkApplicationRequest(
        application_id=_application_id(orchestrator_run_id, plan.build_signature),
        pipeline_run_id=plan.pipeline_run_id,
        pipeline=_JOB_NAME,
        entrypoint="flashflood_data.pipelines.silver_facilities.spark_job",
        snapshots=plan.snapshots,
        build_signature=plan.build_signature,
        output_manifest_uri=f"s3://staging/silver/{_JOB_NAME}/{plan.pipeline_run_id}/result.json",
        arguments=(
            f"osm_object_id={plan.osm_object_id}",
            f"orchestrator_run_id={orchestrator_run_id}",
        ),
    )


def validate_facilities_manifest(
    manifest: object,
    *,
    plan: FacilitiesExecutionPlan,
    result: SparkApplicationResult,
) -> Mapping[str, object]:
    if not isinstance(manifest, dict):
        raise TypeError("facilities Spark output manifest must be a JSON object")
    if (
        manifest.get("application_id"),
        manifest.get("pipeline_run_id"),
        manifest.get("build_signature"),
    ) != (result.application_id, plan.pipeline_run_id, plan.build_signature):
        raise ValueError("facilities Spark output manifest identity is invalid")
    if manifest.get("bundle_complete") is not True:
        raise ValueError("facilities output manifest does not confirm a complete bundle")
    raw_outputs = manifest.get("outputs")
    if not isinstance(raw_outputs, list):
        raise TypeError("facilities Spark output manifest requires outputs")
    manifest_outputs = {
        (row.get("table"), row.get("snapshot_id"), row.get("row_count"), row.get("file_count"))
        for row in raw_outputs
        if isinstance(row, dict)
    }
    result_outputs = {
        (output.table, output.snapshot_id, output.row_count, output.file_count)
        for output in result.published_snapshots
    }
    if len(manifest_outputs) != len(raw_outputs) or manifest_outputs != result_outputs:
        raise ValueError("facilities manifest snapshots do not match the Spark result")
    output_tables = {item.table for item in result.published_snapshots}
    if not set(OUTPUT_TABLES).issubset(output_tables):
        raise ValueError("facilities output bundle is missing one or more business tables")
    if output_tables - set(OUTPUT_TABLES) - _AUXILIARY_OUTPUTS:
        raise ValueError("facilities Spark result contains an unexpected table")
    return manifest


class FacilitiesRuntime:
    """Plan read-only in Airflow; submit transforms and finalize Meta audit after publish."""

    def __init__(
        self,
        *,
        catalog: Any,
        object_store: ObjectStore,
        submitter: Any,
        config: FacilitiesConfig,
        policy: QualityPolicy,
        config_hash: str,
        dataset_rows: Sequence[Mapping[str, object]] = (),
        now: Any | None = None,
    ) -> None:
        self.catalog = catalog
        self.object_store = object_store
        self.submitter = submitter
        self.config = config
        self.policy = policy
        self.config_hash = config_hash
        self.dataset_rows = tuple(dict(row) for row in dataset_rows)
        self.now = now or (lambda: datetime.now(_UTC))
        self.table_store = IcebergTableStore(catalog) if hasattr(catalog, "load_table") else None

    @property
    def algorithm_version(self) -> str:
        return ":".join(
            (
                self.config.mapping_version,
                self.config.geometry_processing_version,
                self.config.algorithm_version,
                self.config.revision_policy_version,
            )
        )

    def _history(self) -> tuple[BuildRecord, ...]:
        if self.table_store is None:
            return ()
        runs = self.table_store.ensure_table(("meta", "pipeline_runs"))
        refs = self.table_store.ensure_table(("meta", "table_snapshot_ref"))
        rows = runs.scan(
            row_filter=EqualTo("job_name", _JOB_NAME),
            selected_fields=("pipeline_run_id", "status", "metrics_json"),
        ).to_arrow().to_pylist()
        run_ids = tuple(str(row["pipeline_run_id"]) for row in rows)
        references: Sequence[Mapping[str, object]] = ()
        if run_ids:
            run_filter = EqualTo("pipeline_run_id", run_ids[0]) if len(run_ids) == 1 else In("pipeline_run_id", run_ids)
            references = refs.scan(
                row_filter=run_filter,
                selected_fields=("pipeline_run_id", "table_name", "role"),
            ).to_arrow().to_pylist()
        outputs: dict[str, list[str]] = {run_id: [] for run_id in run_ids}
        for row in references:
            if row.get("role") == "output":
                outputs[str(row["pipeline_run_id"])].append(str(row["table_name"]))
        history = []
        for row in rows:
            raw = row.get("metrics_json")
            if not isinstance(raw, str):
                continue
            try:
                metrics = json.loads(raw)
            except json.JSONDecodeError as error:
                raise ValueError("invalid facilities pipeline metrics_json") from error
            signature = metrics.get("build_signature") if isinstance(metrics, dict) else None
            if isinstance(signature, str) and signature:
                run_id = str(row["pipeline_run_id"])
                completed = (
                    tuple(dict.fromkeys(outputs[run_id]))
                    if str(row["status"]) in {"succeeded", "succeeded_with_warning"}
                    else ()
                )
                history.append(
                    BuildRecord(
                        pipeline_run_id=run_id,
                        status=str(row["status"]),
                        build_signature=signature,
                        completed_outputs=completed,
                    )
                )
        return tuple(history)

    def plan(self) -> FacilitiesExecutionPlan:
        tables = {}
        for identifier in INPUT_TABLES:
            namespace, name = identifier.split(".")
            table = self.catalog.load_table((namespace, name))
            table.refresh()
            snapshot = table.current_snapshot()
            if snapshot is None:
                raise ValueError(f"facilities input table has no snapshot: {identifier}")
            tables[identifier] = (table, PinnedSnapshot(identifier, int(snapshot.snapshot_id)))
        snapshots = tuple(value[1] for value in tables.values())

        bronze_table, bronze_pin = tables["bronze.osm_feature_raw"]
        bronze_objects = _distinct_bronze_object_ids(
            bronze_table.scan(
                snapshot_id=bronze_pin.snapshot_id,
                selected_fields=("object_id",),
            ).to_arrow_batch_reader()
        )
        source_table, source_pin = tables["meta.source_objects"]
        source_rows = source_table.scan(
            snapshot_id=source_pin.snapshot_id,
            selected_fields=(
                "object_id", "source_id", "status", "provider_issued_at", "available_at",
                "retrieved_at", "first_seen_at",
            ),
        ).to_arrow().to_pylist()
        osm_object_id = select_current_osm_object(
            bronze_object_ids=bronze_objects,
            source_objects=source_rows,
            source_id=self.config.osm_source_id,
        )
        paths_root = Path(os.environ.get("FLASHFLOOD_PROJECT_ROOT", Path.cwd())).resolve()
        aoi_path = (paths_root / self.config.aoi_path).resolve()
        if not aoi_path.is_relative_to(paths_root) or not aoi_path.is_file():
            raise ValueError("configured facilities AOI is missing or outside the project root")
        policy_path = paths_root / self.config.quality_policy_path
        config_path = paths_root / "config/pipelines/silver/facilities.yaml"
        config_hash = hashlib.sha256(
            config_path.read_bytes() + aoi_path.read_bytes() + policy_path.read_bytes()
        ).hexdigest()
        return build_facilities_execution_plan(
            snapshots=snapshots,
            base_config_hash=config_hash,
            policy_id=self.policy.policy_id,
            algorithm_version=self.algorithm_version,
            contract_version=self.config.contract_version,
            osm_object_id=osm_object_id,
            history=self._history(),
        )

    def _ensure_output_tables(self) -> None:
        if self.table_store is None:
            raise TypeError("facilities runtime catalog does not support Iceberg table creation")
        for identifier in (
            ("silver", "dim_facility"),
            ("silver", "facility_basin"),
            ("quarantine", "rejected_rows"),
        ):
            self.table_store.ensure_table(identifier)
        selected = {str(row["dataset_id"]): row for row in self.dataset_rows}
        expected = {
            f"{self.catalog.name}.silver.dim_facility",
            f"{self.catalog.name}.silver.facility_basin",
            f"{self.catalog.name}.quarantine.rejected_rows",
        }
        if self.dataset_rows and set(selected) != expected:
            raise ValueError("facilities dataset registry rows are incomplete")
        recorder = MetaRecorder(self.table_store)
        for row in selected.values():
            recorder.register_dataset(row)

    def _quality_rows(self, manifest: Mapping[str, object]) -> tuple[dict[str, object], ...]:
        return self._decode_quality_rows(manifest.get("quality_rows"))

    @staticmethod
    def _decode_quality_rows(raw_rows: object) -> tuple[dict[str, object], ...]:
        if not isinstance(raw_rows, list) or not raw_rows:
            raise ValueError("facilities Spark outcome requires quality rows")
        rows = []
        for raw in raw_rows:
            if not isinstance(raw, dict) or not isinstance(raw.get("checked_at"), str):
                raise TypeError("facilities manifest quality rows require ISO checked_at")
            row = dict(raw)
            row["checked_at"] = datetime.fromisoformat(row["checked_at"])
            if row["checked_at"].tzinfo is None:
                raise ValueError("facilities quality checked_at must be timezone-aware")
            rows.append(row)
        return tuple(rows)

    def execute(
        self,
        plan: FacilitiesExecutionPlan,
        *,
        orchestrator_run_id: str,
    ) -> dict[str, object]:
        if plan.action == "skip":
            return {
                "status": "skipped",
                "pipeline_run_id": plan.pipeline_run_id,
                "build_signature": plan.build_signature,
                "prior_run_id": plan.prior_run_id,
            }
        self._ensure_output_tables()
        request = facilities_application_request(plan, orchestrator_run_id=orchestrator_run_id)
        if self.table_store is None:
            raise TypeError("facilities runtime catalog does not support Meta audit")
        audit_request = SparkAuditRequest(
            pipeline_run_id=plan.pipeline_run_id,
            orchestrator_run_id=orchestrator_run_id,
            job_name=_JOB_NAME,
            build_signature=plan.build_signature,
            config_hash=self.config_hash,
            policy_id=self.policy.policy_id,
            algorithm_version=self.algorithm_version,
            input_snapshots=plan.snapshots,
            input_object_ids=(plan.osm_object_id,),
            required_outputs=OUTPUT_TABLES,
            started_at=self.now(),
        )
        audit = SparkAudit(MetaRecorder(self.table_store), now=self.now)
        with _timed_audit_phase("meta_audit_start"):
            audit.start(audit_request)
        failure_recorded = False
        try:
            result: SparkApplicationResult = self.submitter.submit(request)
            if result.status == "no_data":
                if result.published_snapshots and any(
                    output.table in OUTPUT_TABLES
                    for output in result.published_snapshots
                ):
                    raise ValueError("no-data Spark result cannot reference business outputs")
                auxiliary = tuple(
                    output
                    for output in result.published_snapshots
                    if output.table in _AUXILIARY_OUTPUTS
                )
                if set(output.table for output in result.published_snapshots) != set(
                    output.table for output in auxiliary
                ):
                    raise ValueError("no-data Spark result contains an unexpected output")
                with _timed_audit_phase("meta_audit_finalize_no_data"):
                    audit.finalize_no_data(
                        audit_request,
                        detail=str(result.detail),
                        quality_rows=self._decode_quality_rows(
                            list(result.quality_rows)
                        ),
                        auxiliary_outputs=auxiliary,
                    )
                failure_recorded = True
                return json.loads(result.to_json())
            if result.status != "succeeded":
                with _timed_audit_phase("meta_audit_finalize_failure"):
                    audit.finalize_failure(
                        audit_request,
                        result.error_code or f"spark_{result.status}",
                    )
                failure_recorded = True
                return json.loads(result.to_json())
            if result.output_manifest_uri != request.output_manifest_uri:
                raise ValueError("Spark result returned a different facilities manifest")
            manifest = json.loads(
                self.object_store.read(_manifest_key(request.output_manifest_uri)).decode("utf-8")
            )
            validate_facilities_manifest(manifest, plan=plan, result=result)
            business = tuple(output for output in result.published_snapshots if output.table in OUTPUT_TABLES)
            auxiliary = tuple(output for output in result.published_snapshots if output.table in _AUXILIARY_OUTPUTS)
            with _timed_audit_phase("meta_audit_finalize_success"):
                audit.finalize_success(
                    audit_request,
                    business,
                    auxiliary_outputs=auxiliary,
                    quality_rows=self._quality_rows(manifest),
                )
            return json.loads(result.to_json())
        except Exception as error:
            if not failure_recorded:
                try:
                    with _timed_audit_phase("meta_audit_finalize_failure"):
                        audit.finalize_failure(
                            audit_request,
                            f"facilities_runtime_{type(error).__name__.lower()}",
                        )
                except Exception as audit_error:  # noqa: BLE001 - preserve the original failure
                    error.add_note(f"Meta failure audit also failed: {audit_error}")
            raise


def build_facilities_runtime(root: Path | None = None) -> FacilitiesRuntime:
    paths = ProjectPaths.discover(root)
    settings = LakehouseSettings(_env_file=paths.root / ".env", project_root=paths.root)
    config_path = paths.root / "config/pipelines/silver/facilities.yaml"
    config = load_facilities_config(config_path)
    policy = load_quality_policy(paths.root / config.quality_policy_path)
    aoi_path = (paths.root / config.aoi_path).resolve()
    if not aoi_path.is_relative_to(paths.root.resolve()) or not aoi_path.is_file():
        raise ValueError("configured facilities AOI is missing or outside the project root")
    config_hash = hashlib.sha256(
        config_path.read_bytes()
        + aoi_path.read_bytes()
        + (paths.root / config.quality_policy_path).read_bytes()
    ).hexdigest()
    catalog = load_polaris_catalog(settings)
    wanted = {
        f"{catalog.name}.silver.dim_facility",
        f"{catalog.name}.silver.facility_basin",
        f"{catalog.name}.quarantine.rejected_rows",
    }
    dataset_rows = tuple(
        row
        for row in load_dataset_registry(
            paths.root / "config/shared/metadata.yaml",
            catalog_name=catalog.name,
        )
        if row["dataset_id"] in wanted
    )
    endpoint = os.environ.get("FLASHFLOOD_SPARK_GATEWAY_URL", "http://spark-submit-gateway:8090")
    return FacilitiesRuntime(
        catalog=catalog,
        object_store=PyArrowS3ObjectStore.from_settings(settings),
        submitter=SparkGatewaySubmitter(endpoint),
        config=config,
        policy=policy,
        config_hash=config_hash,
        dataset_rows=dataset_rows,
    )
