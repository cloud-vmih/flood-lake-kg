"""Pin audited inputs, submit restartable Spark stages, and finalize publications."""

import json
import os
from dataclasses import asdict
from datetime import UTC, datetime

from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.expressions import And, EqualTo, In

from flashflood_data.core.lakehouse import LakehouseSettings
from flashflood_data.core.paths import ProjectPaths
from flashflood_data.pipelines.silver_river.dem import select_dem_tiles
from flashflood_data.pipelines.silver_road.pipeline import digest
from flashflood_data.pipelines.silver_road_routing_profile.config import CONFIG_PATH, load_config
from flashflood_data.pipelines.silver_road_routing_profile.plan import (
    CHECKPOINT_NAMESPACE,
    EDGE,
    OSM,
    PROFILE_JOB,
    QUARANTINE,
    RASTER,
    SOURCE,
    SUCCESS,
    TERRAIN,
    TRAVEL,
    routing_versions,
    stage_request,
)
from flashflood_data.shared.metadata.registry import load_dataset_registry
from flashflood_data.shared.metadata.service import MetaRecorder
from flashflood_data.shared.spark.audit import SparkAudit, SparkAuditRequest
from flashflood_data.shared.spark.manifest import manifest_key
from flashflood_data.shared.spark.models import PinnedSnapshot, PublishedSnapshot
from flashflood_data.shared.spark.parquet_staging import check_dataset
from flashflood_data.shared.spark.submit import SparkGatewaySubmitter
from flashflood_data.storage.iceberg import load_polaris_catalog
from flashflood_data.storage.iceberg_tables import IcebergTableStore
from flashflood_data.storage.object_store import PyArrowS3ObjectStore


def audited_pins(run, refs, role):
    if run["status"] not in SUCCESS or run["published_at"] is None:
        return ()
    return tuple(
        sorted(
            {
                PinnedSnapshot(
                    ".".join(row["table_name"].split(".")[-2:]), row["iceberg_snapshot_id"]
                )
                for row in refs
                if row["role"] == role and row["quality_status"] in {"passed", "warning"}
            }
        )
    )


def select_mountain_objects(objects, coverage, scope_version):
    """Choose one audited revision of the single native-grid mountain layer."""
    parsed = {
        row["object_id"] for row in coverage if row["quality_status"] in {"passed", "warning"}
    }
    candidates = [
        row
        for row in objects
        if row["object_id"] in parsed
        and (
            scope_version is None
            or json.loads(row["selection_json"]).get("routing_aoi_version") == scope_version
        )
    ]
    if not candidates:
        return []

    def revision(row):
        return row["retrieved_at"], row["first_seen_at"]

    latest = max(map(revision, candidates))
    selected = [row for row in candidates if revision(row) == latest]
    if len(selected) != 1:
        raise ValueError("ambiguous mountain raster revision")
    return selected


class RoutingProfileRuntime:
    def __init__(self, catalog, store, submitter, config, registry, checkpoint):
        self.catalog = catalog
        self.store = store
        self.submitter = submitter
        self.config = config
        self.config_hash = digest(config.model_dump(mode="json"))
        self.registry = registry
        self.checkpoint = checkpoint
        self.tables = IcebergTableStore(catalog)

    def _table(self, name):
        return self.catalog.load_table(tuple(name.split(".")))

    def _rows(self, table, fields, **kwargs):
        return self._table(table).scan(selected_fields=fields, **kwargs).to_arrow().to_pylist()

    def _exists(self, table, snapshot_id):
        try:
            return self._table(table).snapshot_by_id(snapshot_id) is not None
        except NoSuchTableError:
            return False

    def _runs(self, job_name, *, run_id=None):
        filters = [
            EqualTo("job_name", job_name),
            In("status", SUCCESS),
        ]
        if run_id is not None:
            filters.append(EqualTo("pipeline_run_id", run_id))
        rows = self._rows(
            "meta.pipeline_runs",
            ("pipeline_run_id", "status", "published_at", "metrics_json"),
            row_filter=And(*filters),
        )
        return sorted(
            (row for row in rows if row["published_at"] is not None),
            key=lambda row: (row["published_at"], row["pipeline_run_id"]),
            reverse=True,
        )

    def _refs(self, run):
        return self._rows(
            "meta.table_snapshot_ref",
            ("table_name", "iceberg_snapshot_id", "role", "quality_status"),
            row_filter=EqualTo("pipeline_run_id", run["pipeline_run_id"]),
        )

    def _audited_output(self, job, table, *, run_id=None):
        for run in self._runs(job, run_id=run_id):
            refs = self._refs(run)
            matches = [pin for pin in audited_pins(run, refs, "output") if pin.table == table]
            for pin in matches:
                if self._exists(pin.table, pin.snapshot_id):
                    return pin, run, refs
        return None

    def _require_output(self, job, table):
        result = self._audited_output(job, table)
        if result is None:
            raise ValueError(f"routing profile requires a retained audited {table} from {job}")
        return result

    def _raster_inputs(self, source_id, property_name, source_pin, *, scope_version=None):
        pin, _, _ = self._require_output(f"bronze_parse:{source_id}", RASTER)
        objects = self._rows(
            SOURCE,
            (
                "object_id",
                "asset_id",
                "source_id",
                "status",
                "checksum",
                "object_uri",
                "retrieved_at",
                "first_seen_at",
                "selection_json",
            ),
            snapshot_id=source_pin.snapshot_id,
            row_filter=And(EqualTo("source_id", source_id), EqualTo("status", "available")),
        )
        if not objects:
            raise ValueError(f"routing profile has no available Raw objects for {source_id}")
        coverage = self._rows(
            RASTER,
            (
                "object_id",
                "band_or_layer",
                "property",
                "object_uri",
                "bbox_wgs84",
                "checksum",
                "quality_status",
            ),
            snapshot_id=pin.snapshot_id,
            row_filter=And(
                EqualTo("property", property_name),
                In("object_id", [row["object_id"] for row in objects]),
            ),
        )
        if property_name == "mountain_class":
            objects = select_mountain_objects(objects, coverage, scope_version)
        tiles = select_dem_tiles(
            coverage, objects, source_id=source_id, property_name=property_name
        )
        if not tiles:
            raise ValueError(f"routing profile has no audited raster tiles for {source_id}")
        # JSON round trips preserve plan comparisons and produce a small XCom.
        return pin, [{**asdict(tile), "bbox_wgs84": list(tile.bbox_wgs84)} for tile in tiles]

    def plan(self, *, road_version=None):
        for run in self._runs("silver_road_network"):
            metadata = json.loads(run["metrics_json"] or "{}").get("build_metadata", {})
            version = metadata.get("road_version")
            if not version or (road_version is not None and road_version != version):
                continue
            refs = self._refs(run)
            edges = {pin.table: pin for pin in audited_pins(run, refs, "output")}
            inputs = {pin.table: pin for pin in audited_pins(run, refs, "input")}
            if (
                EDGE in edges
                and OSM in inputs
                and all(
                    self._exists(pin.table, pin.snapshot_id) for pin in (edges[EDGE], inputs[OSM])
                )
            ):
                graph, osm = edges[EDGE], inputs[OSM]
                break
        else:
            raise ValueError("routing profile requires an audited Road graph and its OSM input")

        source_snapshot = self._table(SOURCE).current_snapshot()
        if source_snapshot is None:
            raise ValueError("routing profile requires the Raw source object inventory")
        source_pin = PinnedSnapshot(SOURCE, source_snapshot.snapshot_id)
        dem_pin, dem = self._raster_inputs(
            self.config.terrain.dem_source_id, "elevation", source_pin
        )
        mountain_pin, mountain = self._raster_inputs(
            self.config.terrain.mountain_source_id,
            "mountain_class",
            source_pin,
            scope_version=metadata.get("routing_aoi_version"),
        )
        pins = tuple(sorted({graph, osm, source_pin, dem_pin, mountain_pin}))
        revisions = {
            "dem_snapshot_id": dem_pin.snapshot_id,
            "mountain_snapshot_id": mountain_pin.snapshot_id,
            "dem": dem,
            "mountain": mountain,
        }
        terrain, travel = routing_versions(pins, version, self.config, selected_tiles=revisions)
        return {
            "road_version": version,
            "terrain_version": terrain,
            "routing_profile_version": travel,
            "snapshots": [asdict(pin) for pin in pins],
            "rasters": revisions,
            "config_hash": self.config_hash,
        }

    def _submit(self, request, stage):
        key = manifest_key(request.output_manifest_uri)
        checksum = digest(request.to_json())
        if self.store.exists(key):
            document = json.loads(self.store.read(key))
            if document.get("request_checksum") == checksum:
                outputs = tuple(PublishedSnapshot(**row) for row in document["outputs"])
                if all(self._exists(out.table, out.snapshot_id) for out in outputs):
                    if stage != "travel":
                        return document, outputs
                    try:
                        check_dataset(
                            self.checkpoint,
                            request.build_signature,
                            "travel",
                            "profile",
                            document["dataset"],
                            namespace=CHECKPOINT_NAMESPACE,
                        )
                    except (FileNotFoundError, ValueError):
                        pass  # Rebuild an expired or incomplete checkpoint from the same pins.
                    else:
                        return document, outputs

        result = self.submitter.submit(request)
        if (
            result.status != "succeeded"
            or result.output_manifest_uri != request.output_manifest_uri
        ):
            raise RuntimeError(result.error_code or "routing_profile_missing_stage_receipt")
        document = json.loads(self.store.read(key))
        outputs = tuple(PublishedSnapshot(**row) for row in document["outputs"])
        if (
            result.application_id != request.application_id
            or document["request_checksum"] != checksum
            or outputs != result.published_snapshots
            or any(not self._exists(out.table, out.snapshot_id) for out in outputs)
        ):
            raise ValueError("routing profile Spark response differs from its receipt")
        return document, outputs

    def _prepare(self, meta, table):
        for name in (table, QUARANTINE):
            self.tables.ensure_table(tuple(name.split(".")))
            identifier = f"{self.catalog.name}.{name}"
            row = self.registry.get(identifier)
            if row is None:
                raise ValueError(f"routing profile dataset registry is missing {identifier}")
            meta.register_dataset(row)

    def execute(
        self, plan, stage, *, terrain_snapshot_id=None, dataset=None, orchestrator_run_id=None
    ):
        if plan["config_hash"] != self.config_hash:
            raise ValueError("routing profile config changed since planning")
        if stage == "travel" and self._audited_output(
            PROFILE_JOB, TRAVEL, run_id=plan["routing_profile_version"]
        ):
            return None
        if stage == "publish":
            cached = self._audited_output(
                PROFILE_JOB, TRAVEL, run_id=plan["routing_profile_version"]
            )
            if cached:
                return cached[0].snapshot_id
            try:
                if dataset is None:
                    raise FileNotFoundError("routing profile checkpoint has no receipt")
                check_dataset(
                    self.checkpoint,
                    plan["routing_profile_version"],
                    "travel",
                    "profile",
                    dataset,
                    namespace=CHECKPOINT_NAMESPACE,
                )
            except (FileNotFoundError, ValueError):
                travel = stage_request(plan, "travel", terrain_snapshot_id=terrain_snapshot_id)
                receipt, _ = self._submit(travel, "travel")
                dataset = receipt["dataset"]

        request = stage_request(
            plan, stage, terrain_snapshot_id=terrain_snapshot_id, dataset=dataset
        )
        if stage == "travel":
            receipt, _ = self._submit(request, stage)
            return receipt["dataset"]

        terrain_stage = stage == "terrain"
        table = TERRAIN if terrain_stage else TRAVEL
        cached = self._audited_output(request.pipeline, table, run_id=request.pipeline_run_id)
        if cached:
            return cached[0].snapshot_id
        meta = MetaRecorder(self.tables)
        audit = SparkAudit(meta)
        audit_request = SparkAuditRequest(
            pipeline_run_id=request.pipeline_run_id,
            orchestrator_run_id=orchestrator_run_id,
            job_name=request.pipeline,
            build_signature=request.build_signature,
            config_hash=(
                digest(self.config.terrain.model_dump(mode="json", exclude={"partitions"}))
                if terrain_stage
                else self.config_hash
            ),
            policy_id=self.config.quality_policy_id,
            algorithm_version=(
                self.config.terrain.algorithm_version
                if terrain_stage
                else self.config.travel_algorithm_version
            ),
            input_snapshots=request.snapshots,
            input_object_ids=tuple(
                sorted(
                    {
                        tile["object_id"]
                        for property_name in ("dem", "mountain")
                        for tile in plan["rasters"][property_name]
                    }
                )
            ),
            required_outputs=(table,),
            started_at=datetime.now(UTC),
            build_metadata={
                "road_version": plan["road_version"],
                "terrain_version": plan["terrain_version"],
                **(
                    {
                        "routing_profile_version": plan["routing_profile_version"],
                        "terrain_snapshot_id": str(terrain_snapshot_id),
                    }
                    if not terrain_stage
                    else {}
                ),
            },
        )
        audit.start(audit_request)
        try:
            self._prepare(meta, table)
            receipt, outputs = self._submit(request, stage)
            business = tuple(out for out in outputs if out.table == table)
            audit.finalize_success(
                audit_request,
                business,
                auxiliary_outputs=tuple(out for out in outputs if out.table == QUARANTINE),
                quality_rows=tuple(
                    {**row, "checked_at": datetime.fromisoformat(row["checked_at"])}
                    for row in receipt["quality_rows"]
                ),
            )
            return business[0].snapshot_id
        except Exception as error:
            try:
                audit.finalize_failure(audit_request, type(error).__name__)
            except Exception as audit_error:  # noqa: BLE001 - preserve the original task failure.
                error.add_note(
                    f"Routing profile failure audit also failed: {type(audit_error).__name__}"
                )
            raise


def build_runtime(root=None):
    paths = ProjectPaths.discover(root)
    settings = LakehouseSettings(_env_file=paths.root / ".env", project_root=paths.root)
    catalog = load_polaris_catalog(settings)
    return RoutingProfileRuntime(
        catalog,
        PyArrowS3ObjectStore.from_settings(settings),
        SparkGatewaySubmitter(
            os.environ.get("FLASHFLOOD_SPARK_GATEWAY_URL", "http://spark-submit-gateway:8090")
        ),
        load_config(paths.root / CONFIG_PATH),
        {
            row["dataset_id"]: row
            for row in load_dataset_registry(
                paths.root / "config/shared/metadata.yaml", catalog_name=catalog.name
            )
        },
        settings.staging_root / "spark-checkpoints",
    )
