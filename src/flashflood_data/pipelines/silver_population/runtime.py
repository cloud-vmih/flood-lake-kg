"""Population snapshot planning, raster staging, Spark submission, and Meta audit."""

from __future__ import annotations

import hashlib
import json
import os
import tempfile
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import urlsplit

from pyiceberg.expressions import EqualTo, In

from flashflood_data.core.lakehouse import LakehouseSettings
from flashflood_data.core.paths import ProjectPaths
from flashflood_data.pipelines.silver_population.config import (
    PopulationConfig,
    admin_boundaries_hash,
    admin_boundary_versions,
    load_population_config,
    population_config_hash,
)
from flashflood_data.pipelines.silver_population.migration import (
    REGIONAL_POPULATION_TABLES,
    migrate_regional_population_count,
)
from flashflood_data.pipelines.silver_population.models import PopulationStagingResult
from flashflood_data.pipelines.silver_population.pipeline import (
    INPUT_TABLES,
    OUTPUT_TABLES,
    PopulationExecutionPlan,
    build_population_execution_plan,
    select_population_object,
)
from flashflood_data.pipelines.silver_population.reader import PopulationCoverage
from flashflood_data.shared.metadata.registry import load_dataset_registry
from flashflood_data.shared.metadata.service import MetaRecorder
from flashflood_data.shared.quality.models import QualityFinding
from flashflood_data.shared.quality.policy import QualityPolicy, load_quality_policy
from flashflood_data.shared.spark.audit import SparkAudit, SparkAuditRequest
from flashflood_data.shared.spark.models import (
    PinnedSnapshot,
    PublishedSnapshot,
    SparkApplicationRequest,
    SparkApplicationResult,
)
from flashflood_data.shared.spark.quality import quality_rows
from flashflood_data.shared.spark.snapshots import BuildRecord
from flashflood_data.shared.spark.submit import SparkGatewaySubmitter
from flashflood_data.storage.iceberg import load_polaris_catalog
from flashflood_data.storage.iceberg_tables import IcebergTableStore
from flashflood_data.storage.object_store import ObjectStore, PyArrowS3ObjectStore

_UTC = UTC
_JOB = "silver_population"
_AUXILIARY = {"quarantine.rejected_rows"}


def _object_key(uri: str) -> str:
    parsed = urlsplit(uri)
    if parsed.scheme != "s3" or not parsed.netloc or not parsed.path.strip("/"):
        raise ValueError("population raster URI must use s3://bucket/key")
    return f"{parsed.netloc}/{parsed.path.strip('/')}"


def _app_id(orchestrator_run_id: str, signature: str) -> str:
    digest = hashlib.sha256(f"{orchestrator_run_id}\x1f{signature}".encode()).hexdigest()[:20]
    return f"silver-population-{digest}"


def _available_at(row: Mapping[str, object]) -> datetime:
    for name in ("provider_issued_at", "available_at", "retrieved_at", "first_seen_at"):
        value = row.get(name)
        if isinstance(value, datetime):
            return value.replace(tzinfo=_UTC) if value.tzinfo is None else value.astimezone(_UTC)
        if isinstance(value, str) and value.strip():
            parsed = datetime.fromisoformat(value.strip())
            return parsed.replace(tzinfo=_UTC) if parsed.tzinfo is None else parsed.astimezone(_UTC)
    raise ValueError("WorldPop object has no usable source availability timestamp")


def population_application_request(plan: PopulationExecutionPlan, stage: PopulationStagingResult,
                                   *, orchestrator_run_id: str) -> SparkApplicationRequest:
    if plan.action == "skip" or stage.row_count < 1:
        raise ValueError("a skipped or empty population build has no Spark application")
    return SparkApplicationRequest(
        application_id=_app_id(orchestrator_run_id, plan.build_signature),
        pipeline_run_id=plan.pipeline_run_id, pipeline=_JOB,
        entrypoint="flashflood_data.pipelines.silver_population.spark_job",
        snapshots=plan.snapshots, build_signature=plan.build_signature,
        output_manifest_uri=f"s3://staging/silver/{_JOB}/{plan.pipeline_run_id}/result.json",
        arguments=(f"object_id={plan.object_id}", f"staged_uri={stage.uri}",
                   f"boundaries_hash={stage.boundaries_hash}"),
    )


class PopulationRuntime:
    def __init__(self, *, catalog: object, object_store: ObjectStore, submitter: object,
                 config: PopulationConfig, policy: QualityPolicy, config_hash: str,
                 root: Path, dataset_rows: Sequence[Mapping[str, object]] = ()) -> None:
        self.catalog, self.object_store, self.submitter = catalog, object_store, submitter
        self.config, self.policy, self.config_hash, self.root = config, policy, config_hash, root
        self.dataset_rows = tuple(dict(row) for row in dataset_rows)
        self.table_store = IcebergTableStore(catalog) if hasattr(catalog, "load_table") else None

    @property
    def algorithm_version(self) -> str:
        return f"{self.config.algorithm_version}:{self.config.revision_policy_version}"

    def _history(self) -> tuple[BuildRecord, ...]:
        if self.table_store is None:
            return ()
        runs = self.table_store.ensure_table(("meta", "pipeline_runs"))
        refs = self.table_store.ensure_table(("meta", "table_snapshot_ref"))
        rows = runs.scan(row_filter=EqualTo("job_name", _JOB),
                         selected_fields=("pipeline_run_id", "status", "metrics_json")).to_arrow().to_pylist()
        ids = tuple(str(row["pipeline_run_id"]) for row in rows)
        references = ()
        if ids:
            filt = EqualTo("pipeline_run_id", ids[0]) if len(ids) == 1 else In("pipeline_run_id", ids)
            references = refs.scan(row_filter=filt,
                selected_fields=("pipeline_run_id", "table_name", "role")).to_arrow().to_pylist()
        outputs: dict[str, list[str]] = {item: [] for item in ids}
        for row in references:
            if row.get("role") == "output":
                outputs[str(row["pipeline_run_id"])].append(str(row["table_name"]))
        result = []
        for row in rows:
            try:
                metrics = json.loads(row.get("metrics_json") or "{}")
            except json.JSONDecodeError as error:
                raise ValueError("invalid population metrics_json in Meta history") from error
            signature = metrics.get("build_signature") if isinstance(metrics, dict) else None
            if signature:
                run_id = str(row["pipeline_run_id"])
                completed = tuple(dict.fromkeys(outputs[run_id])) if row["status"] in {
                    "succeeded", "succeeded_with_warning"} else ()
                result.append(BuildRecord(run_id, str(row["status"]), str(signature), completed))
        return tuple(result)

    def _pin_inputs(self) -> tuple[dict[str, tuple[object, PinnedSnapshot]], tuple[PinnedSnapshot, ...]]:
        tables = {}
        for identifier in INPUT_TABLES:
            namespace, name = identifier.split(".")
            table = self.catalog.load_table((namespace, name))
            table.refresh()
            snapshot = table.current_snapshot()
            if snapshot is None:
                raise ValueError(f"population input table has no snapshot: {identifier}")
            tables[identifier] = (table, PinnedSnapshot(identifier, int(snapshot.snapshot_id)))
        return tables, tuple(item[1] for item in tables.values())

    def plan(self) -> PopulationExecutionPlan:
        tables, snapshots = self._pin_inputs()
        bronze, bronze_pin = tables["bronze.raster_coverage"]
        coverage_ids = tuple(sorted({str(row["object_id"]) for row in bronze.scan(
            snapshot_id=bronze_pin.snapshot_id, selected_fields=("object_id",)
        ).to_arrow().to_pylist() if row.get("object_id")}))
        meta, meta_pin = tables["meta.source_objects"]
        source_rows = meta.scan(snapshot_id=meta_pin.snapshot_id, selected_fields=(
            "object_id", "source_id", "status", "provider_issued_at", "available_at",
            "retrieved_at", "first_seen_at")).to_arrow().to_pylist()
        object_id = select_population_object(coverage_object_ids=coverage_ids,
            source_objects=source_rows, source_id=self.config.source_id)
        return build_population_execution_plan(snapshots=snapshots,
            config_hash=self.config_hash, policy_id=self.policy.policy_id,
            algorithm_version=self.algorithm_version, contract_version=self.config.contract_version,
            object_id=object_id, history=self._history())

    def _reuse_staged_cells(
        self, coverage: PopulationCoverage, scope_hash: str, path: Path, current_key: str,
    ) -> dict[str, object] | None:
        """Reuse successful cell staging when only the regional inputs changed."""
        import pyarrow.parquet as pq

        from flashflood_data.pipelines.silver_population.raster import population_version
        from flashflood_data.shared.spatial_grid import AffineGridDefinition

        if self.config.population_semantics != "count_per_cell":
            return None
        grid = self.config.parent_grid
        grid_version = AffineGridDefinition.create(
            source_id=coverage.source_id, transform=grid.transform,
            width=grid.width, height=grid.height, crs=grid.crs,
        ).source_grid_version
        version = population_version(
            source_id=coverage.source_id, object_id=coverage.object_id,
            checksum=coverage.checksum, semantics=self.config.population_semantics,
            reference_year=coverage.reference_year, scope_hash=scope_hash,
            policy_version=self.config.algorithm_version,
        )
        expected = {
            "source_grid_version": grid_version, "population_version": version,
            "available_at": coverage.available_at,
        }
        for record in reversed(self._history()):
            if not {"silver.source_grid", "silver.population_grid"} <= set(record.completed_outputs):
                continue
            key = f"staging/silver/{_JOB}/{record.pipeline_run_id}/population.parquet"
            if key == current_key or not self.object_store.exists(key):
                continue
            self.object_store.download(key, path)
            parquet = pq.ParquetFile(path)
            names = parquet.schema.names
            for group_index in range(parquet.num_row_groups):
                group = parquet.metadata.row_group(group_index)
                if any(
                    (stats := group.column(names.index(name)).statistics) is None
                    or not stats.has_min_max or stats.null_count != 0
                    or stats.min != value or stats.max != value
                    for name, value in expected.items()
                ):
                    break
            else:
                if parquet.metadata.num_rows:
                    with path.open("rb") as stream:
                        checksum = hashlib.file_digest(stream, "sha256").hexdigest()
                    return {"row_count": parquet.metadata.num_rows, "grid_version": grid_version,
                            "population_version": version, "checksum": checksum}
        return None

    def stage(self, plan: PopulationExecutionPlan) -> PopulationStagingResult:
        import geopandas as gpd

        from flashflood_data.pipelines.silver_population.admin import stage_admin_boundaries
        from flashflood_data.pipelines.silver_population.raster import stage_population_raster
        from flashflood_data.pipelines.silver_population.reader import population_raster_input

        if plan.action == "skip":
            raise ValueError("skip plan does not need raster staging")
        tables = {identifier: self.catalog.load_table(tuple(identifier.split(".")))
                  for identifier in INPUT_TABLES}
        pins = {item.table: item for item in plan.snapshots}
        source_rows = tables["meta.source_objects"].scan(
            snapshot_id=pins["meta.source_objects"].snapshot_id,
            row_filter=EqualTo("object_id", plan.object_id),
            selected_fields=("object_id", "source_id", "status", "provider_issued_at",
                "available_at", "retrieved_at", "first_seen_at")).to_arrow().to_pylist()
        if len(source_rows) != 1 or source_rows[0].get("source_id") != self.config.source_id \
                or source_rows[0].get("status") != "available":
            raise ValueError("pinned Meta snapshot no longer confirms the selected WorldPop object")
        coverage_rows = tables["bronze.raster_coverage"].scan(
            snapshot_id=pins["bronze.raster_coverage"].snapshot_id,
            row_filter=EqualTo("object_id", plan.object_id),
            selected_fields=("object_id", "object_uri", "checksum", "crs", "nodata",
                             "resolution_x", "resolution_y")).to_arrow().to_pylist()
        unique = {tuple(row.get(key) for key in ("object_uri", "checksum", "crs", "nodata",
                  "resolution_x", "resolution_y")) for row in coverage_rows}
        if len(unique) != 1:
            raise ValueError("pinned WorldPop coverage must resolve to one unique raster")
        row = coverage_rows[0]
        coverage = PopulationCoverage(plan.object_id, str(row["object_uri"]),
            str(row["checksum"]), str(row["crs"]), row["nodata"],
            float(row["resolution_x"]), float(row["resolution_y"]),
            self.config.reference_year, self.config.source_id, _available_at(source_rows[0]))
        aoi_path = self.root / self.config.aoi_path
        aoi_frame = gpd.read_parquet(aoi_path, columns=["geometry"])
        if aoi_frame.empty or aoi_frame.crs is None:
            raise ValueError("population AOI must be nonempty and have a CRS")
        aoi = aoi_frame.to_crs("EPSG:4326").geometry.union_all()
        scope_hash = hashlib.sha256(aoi_path.read_bytes()).hexdigest()
        boundary_versions = admin_boundary_versions(self.root)
        boundaries_hash = admin_boundaries_hash(boundary_versions)
        with tempfile.TemporaryDirectory(prefix="silver-population-") as temp:
            temp_path = Path(temp)
            raster_path = temp_path / "source.tif"
            staged_path = temp_path / "population.parquet"
            source_key = _object_key(coverage.object_uri)
            if self.object_store.sha256(source_key) != coverage.checksum:
                raise ValueError("WorldPop Raw checksum does not match pinned Bronze provenance")
            key = f"staging/silver/{_JOB}/{plan.pipeline_run_id}/population.parquet"
            result = self._reuse_staged_cells(coverage, scope_hash, staged_path, key)
            if result is None:
                self.object_store.download(source_key, raster_path)
                raster_input = population_raster_input(coverage, raster_path, self.config)
                result = stage_population_raster(raster_path=raster_path, output_path=staged_path,
                    raster_input=raster_input, aoi_wgs84=aoi, scope_hash=scope_hash,
                    block_size=self.config.block_size, metric_crs=self.config.metric_crs,
                    policy_version=self.config.algorithm_version)
            if int(result["row_count"]) == 0:
                return PopulationStagingResult("", "", 0, str(result["grid_version"]),
                    str(result["population_version"]), plan.object_id, self.config.reference_year)
            if self.object_store.exists(key):
                if self.object_store.sha256(key) != result["checksum"]:
                    raise ValueError("population retry found conflicting staged Parquet bytes")
            else:
                self.object_store.upload(staged_path, key, {"sha256": str(result["checksum"]),
                    "content-type": "application/vnd.apache.parquet"})
            boundaries_path = temp_path / "boundaries.parquet"
            stage_admin_boundaries(self.root, boundaries_path, boundary_versions, aoi)
            if boundary_versions != admin_boundary_versions(self.root):
                raise ValueError("population administrative boundaries changed during staging")
            boundaries_key = key.rsplit("/", 1)[0] + "/boundaries.parquet"
            checksum = hashlib.sha256(boundaries_path.read_bytes()).hexdigest()
            if self.object_store.exists(boundaries_key):
                if self.object_store.sha256(boundaries_key) != checksum:
                    raise ValueError("population retry found conflicting staged boundary bytes")
            else:
                self.object_store.upload(boundaries_path, boundaries_key, {
                    "sha256": checksum, "content-type": "application/vnd.apache.parquet",
                })
        return PopulationStagingResult(f"s3a://{key}", str(result["checksum"]),
            int(result["row_count"]), str(result["grid_version"]),
            str(result["population_version"]), plan.object_id, self.config.reference_year,
            boundaries_hash)

    def _ensure_outputs(self) -> None:
        if self.table_store is None:
            raise TypeError("population runtime catalog cannot create Iceberg tables")
        for table in (*OUTPUT_TABLES, *_AUXILIARY):
            self.table_store.ensure_table(tuple(table.split(".")))
        self.migrate_regional_population_counts()
        selected = {str(row["dataset_id"]): row for row in self.dataset_rows}
        recorder = MetaRecorder(self.table_store)
        for row in selected.values():
            recorder.register_dataset(row)

    def migrate_regional_population_counts(self) -> None:
        for identifier in REGIONAL_POPULATION_TABLES:
            migrate_regional_population_count(self.catalog.load_table(identifier))

    def execute(self, plan: PopulationExecutionPlan, stage: PopulationStagingResult,
                *, orchestrator_run_id: str) -> dict[str, object]:
        if plan.action == "skip":
            self.migrate_regional_population_counts()
            return {"status": "skipped", "pipeline_run_id": plan.pipeline_run_id,
                    "prior_run_id": plan.prior_run_id}
        self._ensure_outputs()
        if self.table_store is None:
            raise TypeError("population runtime catalog cannot audit Meta")
        audit_request = SparkAuditRequest(
            pipeline_run_id=plan.pipeline_run_id, orchestrator_run_id=orchestrator_run_id,
            job_name=_JOB, build_signature=plan.build_signature, config_hash=self.config_hash,
            policy_id=self.policy.policy_id, algorithm_version=self.algorithm_version,
            input_snapshots=plan.snapshots, input_object_ids=(plan.object_id,),
            required_outputs=OUTPUT_TABLES, started_at=datetime.now(_UTC))
        audit = SparkAudit(MetaRecorder(self.table_store))
        audit.start(audit_request)
        if stage.row_count == 0:
            checked_at = datetime.now(_UTC)
            finding = QualityFinding(rule_id="population_cells_available", rule_version="v1",
                status="failed", severity="warning", scope_key="silver.population_grid",
                observed_value={"cell_count": 0}, expected_value={"minimum_cell_count": 1},
                failed_row_count=0)
            audit.finalize_no_data(audit_request,
                detail="no_population_cells_intersect_selected_aoi",
                quality_rows=quality_rows((finding,), pipeline_run_id=plan.pipeline_run_id,
                    dataset_id="silver.population_grid", checked_at=checked_at,
                    snapshot_table="bronze.raster_coverage",
                    snapshot_id=next(item.snapshot_id for item in plan.snapshots
                                     if item.table == "bronze.raster_coverage")))
            return {"status": "no_data", "pipeline_run_id": plan.pipeline_run_id}
        request = population_application_request(plan, stage, orchestrator_run_id=orchestrator_run_id)
        try:
            result: SparkApplicationResult = self.submitter.submit(request)
        except Exception as error:
            audit.finalize_failure(audit_request, f"population_submit_{type(error).__name__.lower()}")
            raise
        if result.status == "no_data":
            decoded = []
            for item in result.quality_rows:
                value = dict(item)
                value["checked_at"] = datetime.fromisoformat(str(value["checked_at"]))
                decoded.append(value)
            auxiliary = tuple(result.published_snapshots)
            if {item.table for item in auxiliary} - _AUXILIARY:
                audit.finalize_failure(audit_request, "population_no_data_unexpected_outputs")
                raise ValueError("population no-data result contains unexpected output tables")
            audit.finalize_no_data(audit_request, detail=result.detail or "population_no_data",
                                   quality_rows=decoded, auxiliary_outputs=auxiliary)
            return json.loads(result.to_json())
        if result.status != "succeeded":
            audit.finalize_failure(audit_request, result.error_code or f"spark_{result.status}")
            return json.loads(result.to_json())
        try:
            if result.output_manifest_uri != request.output_manifest_uri:
                raise ValueError("population Spark result returned an unexpected manifest URI")
            manifest = json.loads(self.object_store.read(_object_key(request.output_manifest_uri)).decode("utf-8"))
            if (manifest.get("application_id"), manifest.get("pipeline_run_id"),
                manifest.get("build_signature"), manifest.get("bundle_complete")) != (
                request.application_id, plan.pipeline_run_id, plan.build_signature, True):
                raise ValueError("population publish manifest failed bundle identity validation")
            raw_outputs = manifest.get("outputs")
            if not isinstance(raw_outputs, list):
                raise TypeError("population publish manifest outputs must be a list")
            snapshots = tuple(PublishedSnapshot(**row) for row in raw_outputs)
            result_outputs = {item.table: item for item in result.published_snapshots}
            if {item.table: item for item in snapshots} != result_outputs:
                raise ValueError("population Spark result and manifest disagree on published snapshots")
            table_names = {item.table for item in snapshots}
            if not set(OUTPUT_TABLES).issubset(table_names) or table_names - set(OUTPUT_TABLES) - _AUXILIARY:
                raise ValueError("population publish manifest contains missing or unexpected tables")
            raw_quality = manifest.get("quality_rows")
            if not isinstance(raw_quality, list) or not raw_quality:
                raise TypeError("population manifest must include quality rows")
            quality = []
            for item in raw_quality:
                value = dict(item)
                value["checked_at"] = datetime.fromisoformat(value["checked_at"])
                quality.append(value)
            business = tuple(item for item in snapshots if item.table in OUTPUT_TABLES)
            auxiliary = tuple(item for item in snapshots if item.table in _AUXILIARY)
            audit.finalize_success(audit_request, business, auxiliary_outputs=auxiliary,
                                   quality_rows=quality)
        except Exception as error:
            audit.finalize_failure(audit_request, f"population_manifest_{type(error).__name__.lower()}")
            raise
        return json.loads(result.to_json())


def build_population_runtime(root: Path | None = None) -> PopulationRuntime:
    paths = ProjectPaths.discover(root)
    settings = LakehouseSettings(_env_file=paths.root / ".env", project_root=paths.root)
    config_path = paths.root / "config/pipelines/silver/population.yaml"
    config = load_population_config(config_path)
    policy = load_quality_policy(paths.root / config.quality_policy_path)
    aoi_path = (paths.root / config.aoi_path).resolve()
    if not aoi_path.is_relative_to(paths.root.resolve()) or not aoi_path.is_file():
        raise ValueError("configured population AOI is missing or outside the project root")
    config_hash = population_config_hash(
        paths.root, config, admin_boundaries_hash(admin_boundary_versions(paths.root))
    )
    catalog = load_polaris_catalog(settings)
    wanted = {f"{catalog.name}.{table}" for table in (*OUTPUT_TABLES, *_AUXILIARY)}
    registry = load_dataset_registry(paths.root / "config/shared/metadata.yaml", catalog_name=catalog.name)
    rows = tuple(row for row in registry if row["dataset_id"] in wanted)
    endpoint = os.environ.get("FLASHFLOOD_SPARK_GATEWAY_URL", "http://spark-submit-gateway:8090")
    return PopulationRuntime(catalog=catalog,
        object_store=PyArrowS3ObjectStore.from_settings(settings),
        submitter=SparkGatewaySubmitter(endpoint), config=config, policy=policy,
        config_hash=config_hash, root=paths.root, dataset_rows=rows)
