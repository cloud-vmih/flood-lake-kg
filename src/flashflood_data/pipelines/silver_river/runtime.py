"""Pin River inputs in Airflow, submit Spark, then finalize durable Meta evidence."""

from __future__ import annotations

import hashlib
import json
import os
from dataclasses import asdict
from datetime import datetime, timezone
from pathlib import Path

from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.expressions import And, EqualTo, In, IsNull

from flashflood_data.core.lakehouse import LakehouseSettings
from flashflood_data.core.paths import ProjectPaths
from flashflood_data.pipelines.silver_river.osm import OSM_SOURCE_ID
from flashflood_data.pipelines.silver_river.pipeline import (
    CORE_INPUTS,
    JOB_NAME,
    OSM_INPUT,
    RIVER_INPUTS,
    RIVER_OUTPUTS,
    SUCCESS,
    RiverBuildPlan,
    plan_river_build,
    river_data_version,
    river_stage_job_name,
    select_current_basin_version,
    select_current_source_object,
)
from flashflood_data.shared.metadata.registry import load_dataset_registry
from flashflood_data.shared.metadata.service import MetaRecorder
from flashflood_data.shared.quality.policy import load_quality_policy
from flashflood_data.shared.spark.audit import SparkAudit, SparkAuditRequest
from flashflood_data.shared.spark.manifest import manifest_key
from flashflood_data.shared.spark.models import (
    PinnedSnapshot,
    PublishedSnapshot,
    SparkApplicationRequest,
    SparkApplicationResult,
)
from flashflood_data.shared.spark.snapshots import BuildRecord
from flashflood_data.shared.spark.submit import SparkGatewaySubmitter
from flashflood_data.storage.iceberg import load_polaris_catalog
from flashflood_data.storage.iceberg_tables import IcebergTableStore
from flashflood_data.storage.object_store import PyArrowS3ObjectStore

_UTC = timezone.utc  # noqa: UP017 - Spark image uses Python 3.10.


def ensure_river_hydraulic_schema(tables):
    """Add only the approved nullable tail fields; preserve legacy data and order."""
    from pyiceberg.types import DoubleType, StringType

    table = tables.ensure_table(("silver", "river_reach_edge"))
    table.refresh()
    approved = {
        "dem_path_length_m": DoubleType(),
        "hydraulic_method": StringType(),
        "hydraulic_quality_status": StringType(),
        "hydraulic_reason_code": StringType(),
        "hydrology_artifact_id": StringType(),
    }
    fields = {f.name: f for f in table.schema().fields}
    for name, expected in approved.items():
        if name in fields and (fields[name].field_type != expected or fields[name].required):
            raise ValueError(f"incompatible River hydraulic field: {name}")
    missing = {name: typ for name, typ in approved.items() if name not in fields}
    if missing:
        with table.update_schema() as update:
            for name, typ in missing.items():
                update.add_column(name, typ, required=False)


def river_application_request(plan: RiverBuildPlan, *, orchestrator_run_id: str):
    if plan.action == "skip":
        raise ValueError("skipped River plan has no application")
    identity = hashlib.sha256((plan.build_signature + ",".join(plan.missing_outputs)).encode())
    application_id = f"silver-river-{identity.hexdigest()[:20]}"
    return SparkApplicationRequest(
        application_id=application_id,
        pipeline_run_id=plan.pipeline_run_id,
        pipeline=JOB_NAME,
        entrypoint="flashflood_data.pipelines.silver_river.spark_job",
        snapshots=plan.snapshots,
        build_signature=plan.build_signature,
        output_manifest_uri=f"s3://staging/silver/{JOB_NAME}/{application_id}/result.json",
        arguments=(
            f"source_object_id={plan.source_object_id}",
            f"basin_version={plan.basin_version}",
            f"dem_object_ids={','.join(plan.dem_object_ids)}",
            f"outputs={','.join(plan.missing_outputs)}",
            f"orchestrator_run_id={orchestrator_run_id}",
            f"config_hash={plan.config_hash}",
            *((f"stage={plan.stage}",) if plan.stage != "full" else ()),
            *((f"osm_object_id={plan.osm_object_id or ''}",) if plan.stage == "osm" else ()),
        ),
    )


def validate_manifest(document, *, plan, request, result):
    """Bind gateway evidence to the exact planned build, including DQ identities."""
    if not isinstance(document, dict):
        raise TypeError("River result manifest must be a mapping")
    expected = {
        "application_id": request.application_id,
        "pipeline_run_id": plan.pipeline_run_id,
        "build_signature": plan.build_signature,
        "algorithm_version": plan.algorithm_version,
        "config_hash": plan.config_hash,
    }
    if any(document.get(k) != v for k, v in expected.items()):
        raise ValueError("River result manifest identity mismatch")
    if result.application_id != request.application_id:
        raise ValueError("River result application identity mismatch")
    if result.output_manifest_uri != request.output_manifest_uri:
        raise ValueError("River result manifest URI mismatch")
    if document.get("dem_object_ids") != list(plan.dem_object_ids):
        raise ValueError("River manifest DEM selection identity mismatch")
    if document.get("stage", "full") != plan.stage or (
        plan.stage == "osm" and document.get("osm_object_id") != plan.osm_object_id
    ):
        raise ValueError("River manifest stage identity mismatch")
    raw = document.get("outputs")
    if not isinstance(raw, list):
        raise TypeError("River manifest requires output snapshots")
    outputs = tuple(PublishedSnapshot(**row) for row in raw)
    names = [out.table for out in outputs]
    if len(set(names)) != len(names) or not set(names) <= set(plan.missing_outputs) | {
        "quarantine.rejected_rows"
    }:
        raise ValueError("River manifest contains duplicate or unexpected outputs")
    if outputs != result.published_snapshots:
        raise ValueError("River manifest output snapshots disagree with gateway result")
    if result.status == "succeeded" and not set(plan.missing_outputs) <= set(names):
        raise ValueError("River manifest lacks required output snapshots")
    if result.status != "succeeded" and set(names) & set(RIVER_OUTPUTS):
        raise ValueError("failed River quality manifest must not declare business outputs")
    if document.get("status", "succeeded") != result.status:
        raise ValueError("River manifest status disagrees with gateway result")
    quality = document.get("quality_rows")
    if not isinstance(quality, list) or not quality:
        raise ValueError("River manifest requires quality rows")
    rows = []
    for raw_row in quality:
        row = dict(raw_row)
        if (
            row.get("pipeline_run_id") != plan.pipeline_run_id
            or row.get("dataset_id") not in RIVER_OUTPUTS
        ):
            raise ValueError("River quality identity mismatch")
        checked = datetime.fromisoformat(row["checked_at"])
        if checked.tzinfo is None or checked.utcoffset() != _UTC.utcoffset(checked):
            raise ValueError("River quality timestamp must use UTC")
        row["checked_at"] = checked
        if (
            result.status == "succeeded"
            and row.get("severity") == "fatal"
            and row.get("status") == "failed"
        ):
            raise ValueError("fatal River quality finding prevents success")
        rows.append(row)
    return outputs, tuple(rows)


class RiverSilverRuntime:
    """Catalog metadata belongs here; reach rows and spatial work belong in Spark."""

    def __init__(
        self,
        *,
        catalog,
        object_store,
        submitter,
        config,
        policy,
        config_hash: str,
        dataset_rows=(),
        now=None,
    ):
        self.catalog, self.object_store, self.submitter = catalog, object_store, submitter
        self.config, self.policy, self.config_hash = config, policy, config_hash
        self.dataset_rows = tuple(dataset_rows)
        self.now = now or (lambda: datetime.now(_UTC))
        self.tables = IcebergTableStore(catalog)

    @property
    def algorithm_version(self):
        return self.config.algorithm_version

    def _snapshot(self, name, *, optional=False):
        try:
            table = self.catalog.load_table(tuple(name.split(".")))
        except NoSuchTableError:
            if optional:
                return None
            raise
        table.refresh()
        current = table.current_snapshot()
        if current is None:
            if optional:
                return None
            raise ValueError(f"River input has no snapshot: {name}")
        return PinnedSnapshot(name, int(current.snapshot_id))

    def _rows(self, name, fields, *, snapshot=None, row_filter=None):
        table = self.catalog.load_table(tuple(name.split(".")))
        kwargs = {"selected_fields": tuple(fields)}
        if snapshot is not None:
            kwargs["snapshot_id"] = snapshot.snapshot_id
        if row_filter is not None:
            kwargs["row_filter"] = row_filter
        return table.scan(**kwargs).to_arrow().to_pylist()

    def _run_rows_and_refs(self, job_name):
        for name in ("pipeline_runs", "table_snapshot_ref"):
            self.tables.ensure_table(("meta", name))
        runs = self._rows(
            "meta.pipeline_runs",
            ("pipeline_run_id", "status", "metrics_json", "published_at"),
            row_filter=EqualTo("job_name", job_name),
        )
        ids = tuple(row["pipeline_run_id"] for row in runs)
        refs = (
            self._rows(
                "meta.table_snapshot_ref",
                ("pipeline_run_id", "table_name", "iceberg_snapshot_id", "role"),
                row_filter=And(In("pipeline_run_id", ids), EqualTo("role", "output")),
            )
            if ids
            else []
        )
        return runs, refs

    def _history(self, stage="full"):
        runs, refs = self._run_rows_and_refs(river_stage_job_name(stage))
        proven: dict[str, set[str]] = {}
        for row in refs:
            name = row["table_name"]
            if name not in RIVER_OUTPUTS:
                continue
            try:
                table = self.catalog.load_table(tuple(name.split(".")))
                if table.snapshot_by_id(row["iceberg_snapshot_id"]) is None:
                    continue
            except NoSuchTableError:
                continue
            proven.setdefault(row["pipeline_run_id"], set()).add(name)
        history = []
        for row in runs:
            if row["status"] not in SUCCESS:
                continue
            metrics = json.loads(row["metrics_json"] or "{}")
            signature = metrics.get("build_signature")
            if isinstance(signature, str) and signature:
                history.append(
                    BuildRecord(
                        row["pipeline_run_id"],
                        row["status"],
                        signature,
                        tuple(sorted(proven.get(row["pipeline_run_id"], ()))),
                    )
                )
        return tuple(history)

    def _select_inputs(self, snapshots, *, include_dem=True):
        by_name = {item.table: item for item in snapshots}
        bronze = self.catalog.load_table(("bronze", "river_reach_raw"))
        ids: set[str] = set()
        # Stream only IDs. Never materialize reach geometry or source attributes in Airflow.
        for batch in bronze.scan(
            snapshot_id=by_name[self.config.input_table].snapshot_id, selected_fields=("object_id",)
        ).to_arrow_batch_reader():
            ids.update(batch["object_id"].to_pylist())
        objects = self._rows(
            "meta.source_objects",
            ("source_id", "object_id", "status", "retrieved_at", "first_seen_at"),
            snapshot=by_name["meta.source_objects"],
            row_filter=EqualTo("source_id", self.config.source_id),
        )
        source_object_id = select_current_source_object(ids, objects, self.config.source_id)
        versions = {
            row["basin_version"]
            for row in self._rows(
                "silver.dim_basin",
                ("basin_version",),
                snapshot=by_name["silver.dim_basin"],
                row_filter=IsNull("valid_to"),
            )
        }
        basin_runs, basin_refs = self._run_rows_and_refs("silver_basin_topology")
        basin_version = select_current_basin_version(versions, basin_runs, basin_refs)
        dem_ids = self._select_dem_inputs(by_name) if include_dem else ()
        return source_object_id, basin_version, dem_ids

    def _select_dem_inputs(self, by_name):
        from flashflood_data.pipelines.silver_river.dem import select_dem_tiles

        dem_objects = self._rows(
            "meta.source_objects",
            (
                "source_id",
                "object_id",
                "asset_id",
                "status",
                "retrieved_at",
                "first_seen_at",
                "checksum",
                "object_uri",
            ),
            snapshot=by_name["meta.source_objects"],
            row_filter=EqualTo("source_id", self.config.dem_source_id),
        )
        ids = tuple(r["object_id"] for r in dem_objects)
        coverage = (
            self._rows(
                self.config.dem_table,
                (
                    "object_id",
                    "band_or_layer",
                    "property",
                    "object_uri",
                    "bbox_wgs84",
                    "checksum",
                    "quality_status",
                ),
                snapshot=by_name[self.config.dem_table],
                row_filter=In("object_id", ids),
            )
            if ids
            else []
        )
        tiles = select_dem_tiles(
            coverage, dem_objects, source_id=self.config.dem_source_id, band=self.config.dem_band
        )
        return tuple(t.object_id for t in tiles)

    def _select_osm_input(self, by_name):
        objects = self._rows(
            "meta.source_objects",
            ("source_id", "object_id", "status", "retrieved_at", "first_seen_at"),
            snapshot=by_name["meta.source_objects"],
            row_filter=And(EqualTo("source_id", OSM_SOURCE_ID), EqualTo("status", "available")),
        )
        ids = tuple(row["object_id"] for row in objects)
        if not ids:
            return None
        table = self.catalog.load_table(tuple(OSM_INPUT.split(".")))
        found = set()
        for batch in table.scan(
            snapshot_id=by_name[OSM_INPUT].snapshot_id,
            row_filter=In("object_id", ids),
            selected_fields=("object_id",),
        ).to_arrow_batch_reader():
            found.update(batch["object_id"].unique().to_pylist())
        return select_current_source_object(found, objects, OSM_SOURCE_ID, optional=True)

    def _plan_stage(
        self,
        snapshots,
        *,
        source_object_id,
        basin_version,
        stage,
        dem_object_ids=(),
        osm_object_id=None,
    ):
        return plan_river_build(
            snapshots,
            config_hash=self.config_hash,
            source_object_id=source_object_id,
            basin_version=basin_version,
            dem_object_ids=dem_object_ids,
            policy_id=self.policy.policy_id,
            algorithm_version=self.algorithm_version,
            contract_version=self.config.contract_version,
            history=self._history(stage),
            stage=stage,
            osm_object_id=osm_object_id,
        )

    def plan_dag(self):
        snapshots = tuple(self._snapshot(name) for name in CORE_INPUTS)
        source_id, basin_version, _ = self._select_inputs(snapshots, include_dem=False)
        core = self._plan_stage(
            snapshots, source_object_id=source_id, basin_version=basin_version, stage="core"
        )
        optional = {
            "osm": self._snapshot(OSM_INPUT, optional=True),
            "hydraulics": self._snapshot(self.config.dem_table, optional=True),
        }
        return {
            "core": core.to_document(),
            **{stage: asdict(pin) if pin is not None else None for stage, pin in optional.items()},
        }

    def _core_output_snapshots(self, core, names):
        refs = self._rows(
            "meta.table_snapshot_ref",
            ("table_name", "iceberg_snapshot_id", "created_at", "quality_status"),
            row_filter=And(
                EqualTo("pipeline_run_id", core.pipeline_run_id), EqualTo("role", "output")
            ),
        )
        pins = []
        for name in names:
            rows = [r for r in refs if r["table_name"] == name and r["quality_status"] != "failed"]
            if not rows:
                raise ValueError(f"River core did not publish snapshot evidence for {name}")
            latest = max(rows, key=lambda r: r["created_at"])
            pins.append(PinnedSnapshot(name, latest["iceberg_snapshot_id"]))
        return tuple(pins)

    def execute_enrichment(self, document, stage, *, orchestrator_run_id):
        if stage not in {"osm", "hydraulics"}:
            raise ValueError("unsupported River enrichment stage")
        if document[stage] is None:
            return {"status": "skipped", "reason": "source_snapshot_unavailable"}
        core = RiverBuildPlan.from_document(document["core"])
        if core.stage != "core":
            raise ValueError("River enrichment requires a core plan")
        names = ("silver.dim_river_reach",)
        if stage == "hydraulics":
            names += ("silver.river_reach_edge",)
        pins = (
            next(s for s in core.snapshots if s.table == "meta.source_objects"),
            PinnedSnapshot(**document[stage]),
            *self._core_output_snapshots(core, names),
        )
        by_name = {s.table: s for s in pins}
        plan = self._plan_stage(
            pins,
            source_object_id=core.source_object_id,
            basin_version=core.basin_version,
            stage=stage,
            dem_object_ids=self._select_dem_inputs(by_name) if stage == "hydraulics" else (),
            osm_object_id=self._select_osm_input(by_name) if stage == "osm" else None,
        )
        return self.execute(plan, orchestrator_run_id=orchestrator_run_id)

    def plan(self):
        snapshots = tuple(self._snapshot(name) for name in RIVER_INPUTS)
        osm_snapshot = self._snapshot(OSM_INPUT, optional=True)
        if osm_snapshot is not None:
            snapshots += (osm_snapshot,)
        source_object_id, basin_version, dem_object_ids = self._select_inputs(snapshots)
        return plan_river_build(
            snapshots,
            config_hash=self.config_hash,
            source_object_id=source_object_id,
            basin_version=basin_version,
            dem_object_ids=dem_object_ids,
            policy_id=self.policy.policy_id,
            algorithm_version=self.algorithm_version,
            contract_version=self.config.contract_version,
            history=self._history(),
        )

    def _prepare_outputs(self):
        for name in (*RIVER_OUTPUTS, "quarantine.rejected_rows"):
            self.tables.ensure_table(tuple(name.split(".")))
        ensure_river_hydraulic_schema(self.tables)
        meta = MetaRecorder(self.tables)
        if self.dataset_rows:
            expected = {
                f"{self.catalog.name}.{name}"
                for name in (*RIVER_OUTPUTS, "quarantine.rejected_rows")
            }
            if {row["dataset_id"] for row in self.dataset_rows} != expected:
                raise ValueError("River dataset registry is incomplete")
            for row in self.dataset_rows:
                meta.register_dataset(row)

    def _outputs_available(self, outputs):
        for output in outputs:
            try:
                table = self.catalog.load_table(tuple(output.table.split(".")))
            except NoSuchTableError:
                return False
            if table.snapshot_by_id(output.snapshot_id) is None:
                return False
        return True

    def _record_failed_evidence(self, meta, plan, outputs, rows):
        """A blocked network may still have durable quarantine and DQ evidence."""
        if not self._outputs_available(outputs):
            raise ValueError("River quarantine evidence references unavailable snapshots")
        meta.record_qualities(rows)
        if not outputs:
            return
        created_at = self.now()
        meta.record_snapshot_refs(
            tuple(
                {
                    "pipeline_run_id": plan.pipeline_run_id,
                    "table_name": out.table,
                    "iceberg_snapshot_id": out.snapshot_id,
                    "role": "output",
                    "quality_status": "failed",
                    "created_at": created_at,
                }
                for out in outputs
            )
        )
        meta.record_lineages(
            tuple(
                {
                    "pipeline_run_id": plan.pipeline_run_id,
                    "input_object_id": None,
                    "input_table": source.table,
                    "input_snapshot_id": source.snapshot_id,
                    "output_table": out.table,
                    "output_snapshot_id": out.snapshot_id,
                    "transform_role": river_stage_job_name(plan.stage),
                    "mapping_version": self.algorithm_version,
                    "created_at": created_at,
                }
                for source in plan.snapshots
                for out in outputs
            )
        )

    def execute(self, plan: RiverBuildPlan, *, orchestrator_run_id: str):
        if plan.config_hash != self.config_hash or plan.algorithm_version != self.algorithm_version:
            raise ValueError("River configuration changed after planning; plan again")
        verified = plan_river_build(
            plan.snapshots,
            config_hash=self.config_hash,
            source_object_id=plan.source_object_id,
            basin_version=plan.basin_version,
            dem_object_ids=plan.dem_object_ids,
            policy_id=self.policy.policy_id,
            algorithm_version=self.algorithm_version,
            contract_version=self.config.contract_version,
            history=(),
            stage=plan.stage,
            osm_object_id=plan.osm_object_id,
        )
        if plan.build_signature != verified.build_signature:
            raise ValueError("River build signature does not match its inputs")
        if plan.action == "skip":
            return {
                "status": "skipped",
                "pipeline_run_id": plan.pipeline_run_id,
                "build_signature": plan.build_signature,
                "prior_run_id": plan.prior_run_id,
            }
        self._prepare_outputs()
        request = river_application_request(plan, orchestrator_run_id=orchestrator_run_id)
        meta = MetaRecorder(self.tables)
        audit = SparkAudit(meta, now=self.now)
        build_metadata = {}
        if plan.stage in {"full", "core"}:
            build_metadata["river_version"] = river_data_version(
                plan.source_object_id, self.config, basin_version=plan.basin_version
            )
        audit_request = SparkAuditRequest(
            pipeline_run_id=plan.pipeline_run_id,
            orchestrator_run_id=orchestrator_run_id,
            job_name=river_stage_job_name(plan.stage),
            build_signature=plan.build_signature,
            config_hash=self.config_hash,
            policy_id=self.policy.policy_id,
            algorithm_version=self.algorithm_version,
            input_snapshots=plan.snapshots,
            input_object_ids=tuple(
                dict.fromkeys(
                    (
                        plan.source_object_id,
                        *plan.dem_object_ids,
                        *((plan.osm_object_id,) if plan.osm_object_id is not None else ()),
                    )
                )
            ),
            required_outputs=plan.missing_outputs,
            started_at=self.now(),
            build_metadata=build_metadata,
        )
        audit.start(audit_request)
        failure_recorded = False
        try:
            key = manifest_key(request.output_manifest_uri)
            manifest = None
            # Reuse successful publication evidence if only Meta audit was interrupted.
            if self.object_store.exists(key):
                manifest = json.loads(self.object_store.read(key).decode())
                if manifest.get("status", "succeeded") == "succeeded":
                    cached = tuple(PublishedSnapshot(**row) for row in manifest.get("outputs", ()))
                    result = SparkApplicationResult(
                        request.application_id, "succeeded", request.output_manifest_uri, cached
                    )
                    validate_manifest(manifest, plan=plan, request=request, result=result)
                    if not self._outputs_available(cached):
                        manifest = None
                else:
                    manifest = None
            if manifest is None:
                result = self.submitter.submit(request)
                if result.output_manifest_uri:
                    if result.output_manifest_uri != request.output_manifest_uri:
                        raise ValueError("River result manifest URI mismatch")
                    manifest = json.loads(self.object_store.read(key).decode())
            if result.status != "succeeded":
                if manifest is not None:
                    outputs, rows = validate_manifest(
                        manifest, plan=plan, request=request, result=result
                    )
                    self._record_failed_evidence(meta, plan, outputs, rows)
                audit.finalize_failure(audit_request, result.error_code or "river_spark_failed")
                failure_recorded = True
                raise RuntimeError(result.error_code or "river_spark_failed")
            outputs, rows = validate_manifest(manifest, plan=plan, request=request, result=result)
            if not self._outputs_available(outputs):
                raise ValueError("River output manifest references an unavailable snapshot")
            business = tuple(out for out in outputs if out.table in plan.missing_outputs)
            auxiliary = tuple(out for out in outputs if out.table == "quarantine.rejected_rows")
            audit.finalize_success(
                audit_request, business, auxiliary_outputs=auxiliary, quality_rows=rows
            )
            return dict(
                status="succeeded",
                pipeline_run_id=plan.pipeline_run_id,
                build_signature=plan.build_signature,
                **{k: v for k, v in json.loads(result.to_json()).items() if k != "status"},
            )
        except Exception as error:
            if not failure_recorded:
                try:
                    audit.finalize_failure(
                        audit_request, f"river_runtime_{type(error).__name__.lower()}"
                    )
                except Exception as audit_error:  # noqa: BLE001 - preserve primary failure.
                    error.add_note(f"River failure audit also failed: {type(audit_error).__name__}")
            raise


def build_river_silver_runtime(root: Path | None = None):
    from flashflood_data.pipelines.silver_river.config import load_river_config

    paths = ProjectPaths.discover(root)
    settings = LakehouseSettings(_env_file=paths.root / ".env", project_root=paths.root)
    config = load_river_config(paths.root / "config/pipelines/silver/river_network.yaml")
    policy_path = paths.root / config.quality_policy_path
    policy = load_quality_policy(policy_path)
    canonical = json.dumps(config.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))
    config_hash = hashlib.sha256(canonical.encode() + policy_path.read_bytes()).hexdigest()
    catalog = load_polaris_catalog(settings)
    ids = {f"{catalog.name}.{name}" for name in (*RIVER_OUTPUTS, "quarantine.rejected_rows")}
    datasets = tuple(
        row
        for row in load_dataset_registry(
            paths.root / "config/shared/metadata.yaml", catalog_name=catalog.name
        )
        if row["dataset_id"] in ids
    )
    return RiverSilverRuntime(
        catalog=catalog,
        object_store=PyArrowS3ObjectStore.from_settings(settings),
        submitter=SparkGatewaySubmitter(
            os.environ.get("FLASHFLOOD_SPARK_GATEWAY_URL", "http://spark-submit-gateway:8090")
        ),
        config=config,
        policy=policy,
        config_hash=config_hash,
        dataset_rows=datasets,
    )
