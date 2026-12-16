"""Plan an audited settlement catalog and replace one complete version."""

import json
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from hashlib import sha256

import geopandas as gpd
import pyarrow as pa
import pyarrow.compute as pc
from pyiceberg.expressions import And, EqualTo
from shapely import from_wkb
from shapely.geometry import Point

from flashflood_data.catalog import sha256_file
from flashflood_data.core.lakehouse import LakehouseSettings
from flashflood_data.core.paths import ProjectPaths
from flashflood_data.pipelines.silver_road_access_points.reader import (
    OSM,
    SETTLEMENT_TAGS,
    WGS84,
    NoAuditedBuildError,
    latest_audited_build,
    pinned_rows,
    project,
    settlement_points,
    table,
)
from flashflood_data.pipelines.silver_road_access_points.runtime import (
    quality_record,
    register_datasets,
)
from flashflood_data.pipelines.silver_settlements.transform import (
    Boundaries,
    Place,
    assign_places,
    catalog_rows,
)
from flashflood_data.shared.metadata.service import MetaRecorder
from flashflood_data.shared.spark.audit import SparkAudit, SparkAuditRequest
from flashflood_data.shared.spark.models import BuildSignature, PinnedSnapshot, PublishedSnapshot
from flashflood_data.storage.iceberg import SourceObjectInventory, load_polaris_catalog
from flashflood_data.storage.iceberg_schemas import table_schema
from flashflood_data.storage.iceberg_tables import IcebergTableStore

JOB = "silver_settlements"
OUTPUT = ("silver", "dim_settlement")
TABLE = ".".join(OUTPUT)
GEONAMES = "bronze.geonames_place_raw"
OSM_SOURCE = "geofabrik_vietnam_snapshot"
GEONAMES_SOURCE = "geonames_vnm"
BASINS = "silver.dim_basin"
POLICY = "settlement-catalog-v1"
ALGORITHM = "settlement-address-match-v1"
SUCCESS = {"succeeded", "succeeded_with_warning"}


@dataclass(frozen=True)
class SettlementPlan:
    snapshots: tuple[PinnedSnapshot, ...]
    osm_object_id: str
    geonames_object_id: str
    basin_version: str
    boundary_version: str
    config_hash: str
    build_signature: str
    previous_snapshot_id: int | None = None
    previous_version: str | None = None

    @property
    def run_id(self):
        return f"{JOB}-{self.build_signature}"

    @classmethod
    def from_document(cls, document):
        return cls(
            **(
                document
                | {
                    "snapshots": tuple(PinnedSnapshot(**item) for item in document["snapshots"]),
                }
            )
        )

    def to_document(self):
        return asdict(self)


class SettlementRuntime:
    def __init__(self, paths, catalog):
        self.paths = paths
        self.catalog = catalog
        self.store = IcebergTableStore(catalog)
        self.meta = MetaRecorder(self.store)
        self.boundary_path = paths.harmonized / "admin" / "admin_commune_2025.geoparquet"

    def _audited_bronze(self, source, name):
        """Select the newest parsed Raw revision and its successfully audited snapshot."""
        dataset_id = f"{self.catalog.name}.{name}"
        lineage_table = table(self.catalog, "meta.lineage_edges")
        objects = SourceObjectInventory(self.catalog).available_objects(source)
        minimum = datetime.min.replace(tzinfo=UTC)

        def data_timestamp(item):
            issued = item.provider_issued_at or item.valid_time or item.available_at
            stamp = datetime.fromisoformat(issued) if issued else item.first_seen_at or minimum
            return stamp if stamp.tzinfo else stamp.replace(tzinfo=UTC)

        bronze = table(self.catalog, name)
        for item in sorted(
            objects, key=lambda row: (data_timestamp(row), row.object_id), reverse=True
        ):
            rows = (
                lineage_table.scan(
                    row_filter=And(
                        EqualTo("input_object_id", item.object_id),
                        EqualTo("output_table", dataset_id),
                    )
                )
                .to_arrow()
                .to_pylist()
            )
            for edge in sorted(rows, key=lambda row: row["created_at"], reverse=True):
                snapshot = edge["output_snapshot_id"]
                if snapshot is None or bronze.snapshot_by_id(snapshot) is None:
                    continue
                run = self.store.get_meta_row(
                    ("meta", "pipeline_runs"),
                    {"pipeline_run_id": edge["pipeline_run_id"]},
                )
                if run and run["status"] in SUCCESS and run["published_at"]:
                    return PinnedSnapshot(name, int(snapshot)), item.object_id
        raise NoAuditedBuildError(f"publish Bronze for {source} before building settlements")

    def plan(self):
        basin_run, basin, pins = latest_audited_build(
            self.catalog, "silver_basin_topology", {(BASINS, "output")}
        )
        basin_version = basin.get("basin_version")
        if not basin_version:
            metrics = json.loads(basin_run.get("metrics_json") or "{}")
            signature = metrics.get("build_signature")
            if not isinstance(signature, str) or not signature:
                raise NoAuditedBuildError("basin topology audit is missing its build signature")
            basin_version = f"basin-{signature[:16]}"
        osm_pin, osm_id = self._audited_bronze(OSM_SOURCE, OSM)
        geonames_pin, geonames_id = self._audited_bronze(GEONAMES_SOURCE, GEONAMES)
        boundary = sha256_file(self.boundary_path)
        config_hash = sha256(
            f"{boundary}:{basin_version}:{osm_id}:{geonames_id}".encode()
        ).hexdigest()
        snapshots = (osm_pin, geonames_pin, pins[BASINS, "output"])
        signature = BuildSignature.create(
            snapshots=snapshots,
            config_hash=config_hash,
            policy_id=POLICY,
            algorithm_version=ALGORITHM,
            contract_version="1",
        )
        previous_snapshot = previous_version = None
        try:
            _, prior, prior_pins = latest_audited_build(self.catalog, JOB, {(TABLE, "output")})
            previous_snapshot = prior_pins[TABLE, "output"].snapshot_id
            previous_version = prior["settlement_version"]
        except NoAuditedBuildError:
            pass
        return SettlementPlan(
            snapshots,
            osm_id,
            geonames_id,
            basin_version,
            boundary,
            config_hash,
            signature.value,
            previous_snapshot,
            previous_version,
        )

    def _read_places(self, plan, pins):
        geonames = pinned_rows(
            self.catalog, pins[GEONAMES], row_filter=EqualTo("object_id", plan.geonames_object_id)
        )
        for row in geonames.to_arrow().to_pylist():
            yield Place(
                GEONAMES_SOURCE,
                row["geoname_id"],
                row["object_id"],
                row["name"],
                "populated_place",
                Point(row["longitude"], row["latitude"]),
            )

        osm = pinned_rows(
            self.catalog,
            pins[OSM],
            row_filter=EqualTo("object_id", plan.osm_object_id),
            selected_fields=(
                "object_id",
                "osm_type",
                "osm_id",
                "tags_json",
                "geometry_wkb",
                "crs",
                "parser_version",
            ),
        )
        for batch in osm.to_arrow_batch_reader():
            selected = batch.filter(pc.match_substring(batch["tags_json"], '"place"')).to_pylist()
            for row in selected:
                tags = json.loads(row["tags_json"])
                kind = tags.get("place")
                if kind not in SETTLEMENT_TAGS or not row["geometry_wkb"] or not row["crs"]:
                    continue
                for point in settlement_points((row,)):
                    yield Place(
                        OSM_SOURCE,
                        point.source_feature_id,
                        plan.osm_object_id,
                        point.name or tags.get("name:vi"),
                        kind,
                        point.point,
                    )

    def _existing_aliases(self, plan):
        if plan.previous_snapshot_id is None:
            return []
        return (
            pinned_rows(
                self.catalog,
                PinnedSnapshot(TABLE, plan.previous_snapshot_id),
                row_filter=EqualTo("settlement_version", plan.previous_version),
                selected_fields=("settlement_id", "source_refs"),
            )
            .to_arrow()
            .to_pylist()
        )

    def _catalog(self, plan):
        communes = gpd.read_parquet(self.boundary_path).to_crs(WGS84)
        if sha256_file(self.boundary_path) != plan.boundary_version:
            raise ValueError("administrative boundaries changed after planning")
        if (
            communes.empty
            or not communes["current_commune_code"].is_unique
            or not communes.is_valid.all()
        ):
            raise ValueError("current commune geometry or codes are invalid")
        admin = Boundaries(zip(communes["current_commune_code"], communes.geometry, strict=True))
        pins = {pin.table: pin for pin in plan.snapshots}
        basin_rows = (
            pinned_rows(
                self.catalog,
                pins[BASINS],
                row_filter=And(
                    EqualTo("basin_version", plan.basin_version),
                    EqualTo("hydrobasins_level", 12),
                ),
                selected_fields=("basin_id", "geometry_wkb", "crs"),
            )
            .to_arrow()
            .to_pylist()
        )
        if not basin_rows:
            raise ValueError("audited Son La L12 basin version is empty")
        basins = Boundaries(
            (row["basin_id"], project(from_wkb(row["geometry_wkb"]), row["crs"], WGS84))
            for row in basin_rows
        )
        places = list(assign_places(self._read_places(plan, pins), admin, basins))
        return catalog_rows(
            places,
            self._existing_aliases(plan),
            version=plan.build_signature,
            boundary_version=plan.boundary_version,
            basin_version=plan.basin_version,
            run_id=plan.run_id,
        )

    def publish(self, plan, *, orchestrator_run_id):
        existing = self.store.get_meta_row(
            ("meta", "pipeline_runs"), {"pipeline_run_id": plan.run_id}
        )
        if existing and existing["status"] in SUCCESS:
            return {"status": "skipped", "settlement_version": plan.build_signature}
        output = self.store.ensure_table(OUTPUT)
        snapshots = plan.snapshots
        if plan.previous_snapshot_id:
            snapshots = (*snapshots, PinnedSnapshot(TABLE, plan.previous_snapshot_id))
        request = SparkAuditRequest(
            pipeline_run_id=plan.run_id,
            orchestrator_run_id=orchestrator_run_id,
            job_name=JOB,
            build_signature=plan.build_signature,
            config_hash=plan.config_hash,
            policy_id=POLICY,
            algorithm_version=ALGORITHM,
            input_snapshots=snapshots,
            required_outputs=(TABLE,),
            started_at=datetime.now(UTC),
            input_object_ids=(plan.osm_object_id, plan.geonames_object_id),
            build_metadata={
                "settlement_version": plan.build_signature,
                "basin_version": plan.basin_version,
                "boundary_version": plan.boundary_version,
            },
        )
        audit = SparkAudit(self.meta)
        audit.start(request)
        try:
            rows = self._catalog(plan)
            if not rows:
                raise ValueError("settlement catalog has no points in Son La")
            register_datasets(self.meta, self.paths.root, {TABLE})
            output.overwrite(
                pa.Table.from_pylist(rows, schema=table_schema(OUTPUT)),
                overwrite_filter=EqualTo("settlement_version", plan.build_signature),
            )
            output.refresh()
            snapshot_id = int(output.current_snapshot().snapshot_id)
            missing = sum(row["quality_status"] == "warning" for row in rows)
            quality = quality_record(
                catalog=self.catalog.name,
                run_id=plan.run_id,
                table_name=TABLE,
                rule_id="settlement_assignment",
                observed={"warned_rows": missing, "rows": len(rows)},
                failed=missing,
                now=datetime.now(UTC),
                snapshot_id=snapshot_id,
            )
            audit.finalize_success(
                request,
                (PublishedSnapshot(TABLE, snapshot_id, len(rows), 0),),
                quality_rows=(quality,),
            )
        except Exception as error:
            audit.finalize_failure(request, f"settlement_{type(error).__name__.lower()}")
            raise
        return {
            "status": "succeeded",
            "settlement_version": plan.build_signature,
            "rows": len(rows),
            "warnings": missing,
        }


def build_runtime():
    paths = ProjectPaths.discover()
    settings = LakehouseSettings(_env_file=paths.root / ".env", project_root=paths.root)
    return SettlementRuntime(paths, load_polaris_catalog(settings))
