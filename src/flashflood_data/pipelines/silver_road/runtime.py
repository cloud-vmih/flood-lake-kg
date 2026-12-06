"""Pin Iceberg inputs, dispatch independent Spark stages, and finalize Road Meta."""

from __future__ import annotations

import json
import logging
import os
from dataclasses import replace
from datetime import UTC, datetime

from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.expressions import And, EqualTo, In, IsNull

from flashflood_data.core.lakehouse import LakehouseSettings
from flashflood_data.core.paths import ProjectPaths
from flashflood_data.pipelines.silver_river.pipeline import (
    select_current_basin_version,
    select_current_source_object,
)
from flashflood_data.pipelines.silver_road.config import load_road_config
from flashflood_data.pipelines.silver_road.pipeline import (
    CONFIG_PATH,
    INPUTS,
    JOB_NAME,
    OUTPUTS,
    SUCCESS,
    configuration_hash,
    plan_road_build,
    stage_request,
)
from flashflood_data.pipelines.silver_road.staging import (
    QUARANTINE,
    check_dataset,
    validate_receipt,
)
from flashflood_data.pipelines.study_area.routing import (
    ROUTING_OSM_PARSER_VERSION,
    load_routing_aoi,
    routing_osm_parser_version,
)
from flashflood_data.shared.metadata.registry import load_dataset_registry
from flashflood_data.shared.metadata.service import MetaRecorder
from flashflood_data.shared.quality.policy import load_quality_policy
from flashflood_data.shared.spark.audit import SparkAudit, SparkAuditRequest
from flashflood_data.shared.spark.manifest import manifest_key
from flashflood_data.shared.spark.models import PinnedSnapshot
from flashflood_data.shared.spark.snapshots import BuildRecord
from flashflood_data.shared.spark.submit import SparkGatewaySubmitter
from flashflood_data.storage.iceberg import load_polaris_catalog
from flashflood_data.storage.iceberg_tables import IcebergTableStore
from flashflood_data.storage.object_store import PyArrowS3ObjectStore

logger = logging.getLogger(__name__)


def _has_osm_node_refs(table, snapshot_id, object_id):
    pinned_schema = table.scan(snapshot_id=snapshot_id).projection()
    if not any(field.name == "osm_node_refs" for field in pinned_schema.fields):
        return False
    # PyIceberg can project lists, but its Arrow filter cannot use NotNull on a list.
    scan = table.scan(
        snapshot_id=snapshot_id,
        selected_fields=("osm_node_refs",),
        row_filter=EqualTo("object_id", object_id),
    )
    with scan.to_arrow_batch_reader() as reader:
        return any(batch.num_rows > batch.column(0).null_count for batch in reader)


class RoadRuntime:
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

    def _pin(self, name):
        snapshot = self._table(name).current_snapshot()
        if snapshot is None:
            raise ValueError(f"Road input has no snapshot: {name}")
        return PinnedSnapshot(name, int(snapshot.snapshot_id))

    def _scan(self, name, fields, **kwargs):
        return self._table(name).scan(selected_fields=fields, **kwargs)

    def _runs(self, job_name):
        runs = (
            self._scan(
                "meta.pipeline_runs",
                ("pipeline_run_id", "status", "metrics_json", "published_at"),
                row_filter=EqualTo("job_name", job_name),
            )
            .to_arrow()
            .to_pylist()
        )
        if not runs:
            return runs, []
        refs = (
            self._scan(
                "meta.table_snapshot_ref",
                ("pipeline_run_id", "table_name", "iceberg_snapshot_id", "role"),
                row_filter=And(
                    In("pipeline_run_id", [row["pipeline_run_id"] for row in runs]),
                    EqualTo("role", "output"),
                ),
            )
            .to_arrow()
            .to_pylist()
        )
        return runs, refs

    def _snapshot_exists(self, table, snapshot_id):
        try:
            return self._table(table).snapshot_by_id(snapshot_id) is not None
        except NoSuchTableError:
            return False

    def _history(self):
        runs, refs = self._runs(JOB_NAME)
        proven = {}
        for row in refs:
            name = row["table_name"]
            if name in OUTPUTS and self._snapshot_exists(name, row["iceberg_snapshot_id"]):
                proven.setdefault(row["pipeline_run_id"], set()).add(name)
        return tuple(
            BuildRecord(
                row["pipeline_run_id"],
                row["status"],
                signature,
                tuple(sorted(proven.get(row["pipeline_run_id"], ()))),
            )
            for row in runs
            if row["status"] in SUCCESS
            and (signature := json.loads(row["metrics_json"] or "{}").get("build_signature"))
        )

    def _audited_routing_osm_pin(self, source_object_id, scope):
        table = INPUTS[0]
        qualified = f"{self.catalog.name}.{table}"
        runs, refs = self._runs("bronze_parse:geofabrik_vietnam_snapshot")
        succeeded = {
            row["pipeline_run_id"]: row["published_at"]
            for row in runs
            if row["status"] in SUCCESS and row["published_at"] is not None
        }
        proven = {
            (row["pipeline_run_id"], row["iceberg_snapshot_id"])
            for row in refs
            if row["table_name"] == qualified and row["pipeline_run_id"] in succeeded
        }
        candidates = []
        if proven:
            lineage = self._scan(
                "meta.lineage_edges",
                ("pipeline_run_id", "output_snapshot_id", "mapping_version"),
                row_filter=And(
                    EqualTo("input_object_id", source_object_id), EqualTo("output_table", qualified),
                ),
            ).to_arrow().to_pylist()
            for row in lineage:
                run_id, snap = row["pipeline_run_id"], row["output_snapshot_id"]
                version = row["mapping_version"] or ""
                if (
                    (run_id, snap) in proven
                    and version.startswith(f"{ROUTING_OSM_PARSER_VERSION}|")
                    and version.endswith(f"|road_aoi:{scope}")
                ):
                    candidates.append((succeeded[run_id], run_id, snap))
        for _, _, snap in sorted(candidates, reverse=True):
            if self._snapshot_exists(table, snap):
                return PinnedSnapshot(table, snap)
        raise ValueError(f"No audited Bronze OSM snapshot for object {source_object_id} and {scope}")

    def plan(self):
        scope = (
            load_routing_aoi(self.aoi_dir).version
            if self.config.network_scope == "routing" else None
        )
        pins = {name: self._pin(name) for name in INPUTS}
        source_rows = (
            self._scan(
                INPUTS[1],
                ("object_id", "source_id", "status", "retrieved_at", "first_seen_at"),
                snapshot_id=pins[INPUTS[1]].snapshot_id,
                row_filter=And(
                    EqualTo("source_id", self.config.source_id), EqualTo("status", "available")
                ),
            )
            .to_arrow()
            .to_pylist()
        )
        candidate_ids = {row["object_id"] for row in source_rows}
        if not candidate_ids:
            raise ValueError("No available Raw Geofabrik revision")
        parsed = set()
        parsed_filter = And(
            In("object_id", candidate_ids),
            And(
                EqualTo("osm_type", "way"),
                In("quality_status", ("passed", "warning")),
            ),
        )
        if scope is not None:
            parsed_filter = And(
                parsed_filter, EqualTo("parser_version", routing_osm_parser_version(scope))
            )
        for batch in self._scan(
            INPUTS[0],
            ("object_id",),
            snapshot_id=pins[INPUTS[0]].snapshot_id,
            row_filter=parsed_filter,
        ).to_arrow_batch_reader():
            parsed.update(batch.column("object_id").unique().to_pylist())
        if scope is not None and not parsed:
            raise ValueError(
                f"No Bronze OSM object was parsed for {scope}. Reparse Geofabrik from Raw first."
            )
        source_object = select_current_source_object(parsed, source_rows, self.config.source_id)
        if scope is not None:
            pins[INPUTS[0]] = self._audited_routing_osm_pin(source_object, scope)
        if self.config.require_osm_node_refs and not _has_osm_node_refs(
            self._table(INPUTS[0]), pins[INPUTS[0]].snapshot_id, source_object
        ):
            raise ValueError(
                f"Road OSM object {source_object} has no node refs at the pinned snapshot. "
                "Reparse this Geofabrik object with the current Bronze OSM parser first."
            )
        versions = (
            self._scan(
                INPUTS[2],
                ("basin_version",),
                snapshot_id=pins[INPUTS[2]].snapshot_id,
                row_filter=IsNull("valid_to"),
            )
            .to_arrow()["basin_version"]
            .unique()
            .to_pylist()
        )
        runs, refs = self._runs("silver_basin_topology")
        basin_version = select_current_basin_version(versions, runs, refs)
        return plan_road_build(
            tuple(pins.values()),
            source_object_id=source_object,
            basin_version=basin_version,
            config_hash=self.config_hash,
            algorithm_version=self.config.algorithm_version,
            policy_id=self.policy.policy_id,
            contract_version=self.config.contract_version,
            history=self._history(),
            routing_aoi_version=scope,
        )

    def _check_outputs(self, outputs):
        return all(self._snapshot_exists(out.table, out.snapshot_id) for out in outputs)

    def _read_manifest(self, key):
        return json.loads(self.store.read(key))

    def _execute(self, plan, stage, dependencies):
        request = stage_request(plan, stage, dependencies)
        key = manifest_key(request.output_manifest_uri)
        if self.store.exists(key):
            document = self._read_manifest(key)
            if document.get("status") == "succeeded":
                outputs = validate_receipt(document, request, stage, OUTPUTS)
                try:
                    for name, dataset in document["datasets"].items():
                        check_dataset(self.checkpoint, plan.build_signature, stage, name, dataset)
                except (FileNotFoundError, ValueError) as error:
                    logger.warning("Rebuilding %s stage: %s", stage, error)
                else:
                    expected = (
                        document["input_snapshots"] == dependencies[0]["input_snapshots"]
                        if dependencies
                        else True
                    )
                    pins_available = all(
                        self._snapshot_exists(pin["table"], pin["snapshot_id"])
                        for pin in document["input_snapshots"]
                    )
                    if expected and pins_available and self._check_outputs(outputs):
                        return document, outputs, None
        result = self.submitter.submit(request)
        if result.application_id != request.application_id:
            raise ValueError("Road Spark response application ID mismatch")
        if result.output_manifest_uri is None:
            raise RuntimeError(result.error_code or "road_missing_stage_receipt")
        if result.output_manifest_uri != request.output_manifest_uri:
            raise ValueError("Road Spark response manifest URI mismatch")
        document = self._read_manifest(key)
        outputs = validate_receipt(document, request, stage, OUTPUTS)
        if document["status"] != result.status or outputs != result.published_snapshots:
            raise ValueError("Road Spark response differs from its receipt")
        if not self._check_outputs(outputs):
            raise ValueError("Road output Iceberg snapshot is unavailable")
        return document, outputs, result.error_code

    def _prepare_outputs(self, meta):
        for name in (*OUTPUTS, QUARANTINE):
            self.tables.ensure_table(tuple(name.split(".")))
        expected = {f"{self.catalog.name}.{name}" for name in (*OUTPUTS, QUARANTINE)}
        if {row["dataset_id"] for row in self.registry} != expected:
            raise ValueError("Road dataset registry is incomplete")
        for row in self.registry:
            meta.register_dataset(row)

    def execute(self, plan, stage, dependencies=(), *, orchestrator_run_id=None):
        if plan.action == "skip":
            return {"stage": stage, "status": "skipped", "build_signature": plan.build_signature}
        if plan.config_hash != self.config_hash:
            raise ValueError("Road configuration changed since planning")
        if stage != "publish":
            document, _, _ = self._execute(plan, stage, dependencies)
            return document

        # A task replay after the final audit commit must preserve durable success.
        if any(
            run.build_signature == plan.build_signature
            and set(run.completed_outputs) == set(OUTPUTS)
            for run in self._history()
        ):
            return {"stage": stage, "status": "skipped", "build_signature": plan.build_signature}
        meta = MetaRecorder(self.tables)
        audit = SparkAudit(meta)
        audit_request = SparkAuditRequest(
            pipeline_run_id=plan.pipeline_run_id,
            orchestrator_run_id=orchestrator_run_id,
            job_name=JOB_NAME,
            build_signature=plan.build_signature,
            config_hash=self.config_hash,
            policy_id=plan.policy_id,
            algorithm_version=plan.algorithm_version,
            input_snapshots=plan.snapshots,
            input_object_ids=(plan.source_object_id,),
            required_outputs=OUTPUTS,
            started_at=datetime.now(UTC),
            build_metadata={
                "road_version": plan.road_version,
                "basin_version": plan.basin_version,
                **(
                    {
                        "routing_aoi_version": plan.routing_aoi_version,
                        "routing_gateway_nodes": dependencies[1]["datasets"]["gateway_nodes"],
                    }
                    if plan.routing_aoi_version else {}
                ),
            },
        )
        audit.start(audit_request)
        try:
            self._prepare_outputs(meta)
            document, outputs, error_code = self._execute(plan, stage, dependencies)
            audit_request = replace(
                audit_request,
                input_snapshots=tuple(PinnedSnapshot(**pin) for pin in document["input_snapshots"]),
            )
            rows = tuple(
                {**row, "checked_at": datetime.fromisoformat(row["checked_at"])}
                for row in document["quality_rows"]
            )
            business = tuple(out for out in outputs if out.table in OUTPUTS)
            auxiliary = tuple(out for out in outputs if out.table == QUARANTINE)
            if document["status"] == "failed":
                meta.record_qualities(rows)
                created_at = datetime.now(UTC)
                evidence = [
                    (pin.table, pin.snapshot_id, "input") for pin in audit_request.input_snapshots
                ] + [(out.table, out.snapshot_id, "output") for out in auxiliary]
                meta.record_snapshot_refs(
                    tuple(
                        {
                            "pipeline_run_id": plan.pipeline_run_id,
                            "table_name": table,
                            "iceberg_snapshot_id": snapshot_id,
                            "role": role,
                            "quality_status": "failed",
                            "created_at": created_at,
                        }
                        for table, snapshot_id, role in evidence
                    )
                )
                if auxiliary:
                    meta.record_lineages(
                        tuple(
                            {
                                "pipeline_run_id": plan.pipeline_run_id,
                                "input_object_id": plan.source_object_id,
                                "input_table": None,
                                "input_snapshot_id": None,
                                "output_table": out.table,
                                "output_snapshot_id": out.snapshot_id,
                                "transform_role": JOB_NAME,
                                "mapping_version": plan.algorithm_version,
                                "created_at": created_at,
                            }
                            for out in auxiliary
                        )
                    )
                raise RuntimeError(error_code or "road_quality_blocked")
            audit.finalize_success(
                audit_request, business, auxiliary_outputs=auxiliary, quality_rows=rows
            )
            return {
                "stage": stage,
                "status": document["status"],
                "road_version": plan.road_version,
                "pipeline_run_id": plan.pipeline_run_id,
                "outputs": document["outputs"],
                "elapsed_seconds": document["elapsed_seconds"],
            }
        except Exception as error:
            try:
                code = (
                    "road_quality_blocked"
                    if str(error) == "road_quality_blocked"
                    else ("road_runtime_" + type(error).__name__.lower())
                )
                audit.finalize_failure(audit_request, code)
            except Exception as audit_error:  # noqa: BLE001 - keep the original failure.
                error.add_note(f"Road failure audit also failed: {type(audit_error).__name__}")
            raise


def build_road_runtime(root=None):
    paths = ProjectPaths.discover(root)
    settings = LakehouseSettings(_env_file=paths.root / ".env", project_root=paths.root)
    config = load_road_config(paths.root / CONFIG_PATH)
    policy_path = paths.root / config.quality_policy_path
    catalog = load_polaris_catalog(settings)
    registered = {f"{catalog.name}.{name}" for name in (*OUTPUTS, QUARANTINE)}
    registry = tuple(
        row
        for row in load_dataset_registry(
            paths.root / "config/shared/metadata.yaml", catalog_name=catalog.name
        )
        if row["dataset_id"] in registered
    )
    return RoadRuntime(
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
