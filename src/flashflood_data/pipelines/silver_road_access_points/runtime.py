"""Plan, stage and publish access points using audited Iceberg input versions."""

from __future__ import annotations

import json
from collections import Counter, defaultdict
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import pyarrow.parquet as pq
import yaml
from pyiceberg.expressions import EqualTo, IsNull
from shapely import from_wkb, to_wkb

from flashflood_data.core.lakehouse import LakehouseSettings
from flashflood_data.core.paths import ProjectPaths
from flashflood_data.pipelines.silver_road_access_points import reader
from flashflood_data.pipelines.silver_road_access_points.schemas import ACCESS_POINTS
from flashflood_data.pipelines.silver_road_access_points.snap import RoadCandidate, SnapIndex
from flashflood_data.shared.metadata.registry import load_dataset_registry
from flashflood_data.shared.metadata.service import MetaRecorder
from flashflood_data.shared.spark.audit import SparkAudit, SparkAuditRequest
from flashflood_data.shared.spark.models import BuildSignature, PinnedSnapshot, PublishedSnapshot
from flashflood_data.storage.iceberg import load_polaris_catalog
from flashflood_data.storage.iceberg_schemas import table_schema
from flashflood_data.storage.iceberg_tables import IcebergTableStore
from flashflood_data.storage.object_store import ObjectPublisher, PyArrowS3ObjectStore

JOB = "silver_road_access_points"
OUTPUT = ".".join(ACCESS_POINTS)
POLICY_ID = "road-access-snap-v1"
ALGORITHM = "oriented-road-access-v1"


def register_datasets(meta: MetaRecorder, root: Path, names: set[str]) -> None:
    catalog = meta.store.catalog.name
    expected = {f"{catalog}.{name}" for name in names}
    rows = {
        row["dataset_id"]: row
        for row in load_dataset_registry(root / "config/shared/metadata.yaml", catalog_name=catalog)
        if row["dataset_id"] in expected
    }
    if set(rows) != expected:
        raise ValueError("routing dataset contracts are missing from the Meta registry")
    for row in rows.values():
        meta.register_dataset(row)


def quality_record(
    *, catalog: str, run_id: str, table_name: str, rule_id: str, observed: object,
    failed: int, now: datetime, snapshot_id: int | None = None,
) -> dict:
    return {
        "pipeline_run_id": run_id, "check_phase": "post_commit" if snapshot_id else "pre_commit",
        "dataset_id": f"{catalog}.{table_name}", "rule_id": rule_id, "rule_version": "v1",
        "scope_key": "all", "severity": "warning", "status": "failed" if failed else "passed",
        "observed_value_json": json.dumps(observed, sort_keys=True),
        "expected_value_json": None, "failed_row_count": failed, "sample_uri": None,
        "snapshot_table": table_name if snapshot_id else None, "snapshot_id": snapshot_id,
        "checked_at": now,
    }


@dataclass(frozen=True)
class AccessPlan:
    road_version: str
    routing_aoi_version: str
    source_object_id: str
    snapshots: tuple[PinnedSnapshot, ...]
    config_hash: str
    build_signature: str

    @property
    def pipeline_run_id(self) -> str:
        return f"{JOB}-{self.build_signature}"

    @property
    def access_build_version(self) -> str:
        return self.build_signature

    @property
    def staging_key(self) -> str:
        return f"silver/road_access_points/{self.build_signature}/points.parquet"

    def to_document(self) -> dict:
        return asdict(self)

    @classmethod
    def from_document(cls, document: dict) -> AccessPlan:
        fields = dict(document)
        fields["snapshots"] = tuple(PinnedSnapshot(**pin) for pin in fields["snapshots"])
        return cls(**fields)


def _coverage(rows: list[dict]) -> dict:
    counts = defaultdict(Counter)
    for row in rows:
        counts[row["destination_group"] or row["point_type"]][row["snap_status"]] += 1
    return {
        group: {
            "total": sum(statuses.values()), "snapped": statuses["snapped"],
            "snap_rate": statuses["snapped"] / sum(statuses.values()),
            "by_status": dict(statuses),
        }
        for group, statuses in counts.items()
    }


def _candidate(edge: dict, tags: dict, config: dict) -> RoadCandidate:
    keys = (config["vehicle_osm_key"], "motor_vehicle", "vehicle", "access")
    access = next((tags[key] for key in keys if tags.get(key)), None)
    highway_class = edge["highway_class"]
    explicit_entry = highway_class in config["explicit_entry_highway_classes"]
    eligible = (
        (highway_class in config["candidate_highway_classes"] or explicit_entry)
        and access not in config["disallowed_access"]
    )
    layer = edge["osm_layer"] or ("1" if edge["bridge"] else "-1" if edge["tunnel"] else "0")
    return RoadCandidate(
        edge["road_edge_id"], reader.project(from_wkb(edge["geometry_wkb"]), edge["crs"], config["metric_crs"]),
        eligible=eligible, is_grade_separated=bool(edge["bridge"] or edge["tunnel"] or layer != "0"),
        layer=layer, requires_explicit_entry=explicit_entry,
    )


class AccessRuntime:
    def __init__(self, paths: ProjectPaths, catalog, object_store) -> None:
        self.paths = paths
        self.catalog = catalog
        self.store = IcebergTableStore(catalog)
        self.meta = MetaRecorder(self.store)
        self.staging = ObjectPublisher(object_store, "staging")
        config_bytes = (paths.root / "config/pipelines/silver/road_access_points.yaml").read_bytes()
        self.config = yaml.safe_load(config_bytes)
        reviewed_path = self.config.get("reviewed_points_path")
        self.reviewed = b""
        if reviewed_path:
            path = (paths.root / reviewed_path).resolve()
            if not path.is_relative_to(paths.root) or path.suffix != ".geojson":
                raise ValueError("reviewed points require a repository-relative GeoJSON file")
            self.reviewed = path.read_bytes()
        self.reviewed_version = sha256(self.reviewed).hexdigest()
        self.config_hash = sha256(config_bytes + b"\0" + self.reviewed).hexdigest()

    def plan(self, *, road_version: str | None = None) -> AccessPlan:
        metadata, object_id, road_pins = reader.graph_sources(self.catalog, road_version=road_version)
        scope_version = metadata.get("routing_aoi_version")
        if not scope_version:
            raise ValueError("publish a Road graph with a versioned routing AOI before building access points")
        _, _, facility = reader.latest_audited_build(
            self.catalog, "silver_facilities", {(reader.FACILITIES, "output")},
        )
        snapshots = tuple(sorted((*road_pins.values(), facility[(reader.FACILITIES, "output")])))
        signature = BuildSignature.create(
            snapshots=snapshots,
            config_hash=sha256(f"{self.config_hash}:{metadata['road_version']}:{scope_version}".encode()).hexdigest(),
            policy_id=POLICY_ID, algorithm_version=ALGORITHM, contract_version="1",
        )
        return AccessPlan(metadata["road_version"], scope_version, object_id, snapshots, self.config_hash, signature.value)

    def snap(self, plan: AccessPlan) -> dict:
        if plan.config_hash != self.config_hash:
            raise ValueError("access-point configuration changed after planning")
        existing = self.staging.find_existing(plan.staging_key, "application/x-parquet")
        if existing is not None:
            return {"checksum": existing.checksum, "build_signature": plan.build_signature}
        rows = self._snap_rows(plan)
        with TemporaryDirectory(prefix="road-access-") as directory:
            file_path = Path(directory) / "points.parquet"
            pq.write_table(pa.Table.from_pylist(rows, schema=table_schema(ACCESS_POINTS)), file_path)
            receipt = self.staging.publish_file(
                file_path, final_key=plan.staging_key, run_id=plan.pipeline_run_id,
                media_type="application/x-parquet",
            )
        return {"checksum": receipt.checksum, "build_signature": plan.build_signature}

    def _snap_rows(self, plan: AccessPlan) -> list[dict]:
        from flashflood_data.pipelines.study_area.routing import load_routing_aoi

        scope = load_routing_aoi(self.paths.harmonized / "aoi", version=plan.routing_aoi_version)
        pins = {pin.table: pin for pin in plan.snapshots}
        edges = reader.pinned_rows(
            self.catalog, pins[reader.ROAD_EDGES], row_filter=EqualTo("road_version", plan.road_version),
        ).to_arrow().to_pylist()
        nodes = reader.pinned_rows(
            self.catalog, pins[reader.ROAD_NODES], row_filter=EqualTo("road_version", plan.road_version),
        ).to_arrow().to_pylist()
        facility_rows = reader.pinned_rows(
            self.catalog, pins[reader.FACILITIES], row_filter=IsNull("valid_to"),
        ).to_arrow().to_pylist()
        osm_tags = {}
        points = []
        way_ids = {str(edge["osm_way_id"]) for edge in edges}
        for osm in reader.osm_rows(self.catalog, pins[reader.OSM], plan.source_object_id):
            if osm["osm_type"] == "way" and osm["osm_id"] in way_ids:
                osm_tags[osm["osm_id"]] = json.loads(osm["tags_json"])
            points.extend(reader.settlement_points((osm,)))
        points.extend(reader.facility_points(facility_rows))
        points = [point for point in points if scope.geometry.covers(point.point)]
        points.extend(reader.boundary_gateways(edges, nodes, scope.geometry, scope.version))
        if self.reviewed:
            points.extend(
                point for point in reader.reviewed_points(self.reviewed, self.reviewed_version)
                if point.point_type == "external_gateway" or scope.geometry.covers(point.point)
            )
        index = SnapIndex(
            [_candidate(edge, osm_tags.get(str(edge["osm_way_id"]), {}), self.config) for edge in edges],
            max_distance_m=self.config["max_distance_m"], ambiguity_m=self.config["ambiguity_m"],
        )
        projected_crs = self.config["metric_crs"]
        results = []
        for point in sorted(points, key=lambda item: item.access_point_id):
            location = reader.project(point.point, reader.WGS84, projected_crs)
            entrance = (
                reader.project(point.entrance, reader.WGS84, projected_crs)
                if point.entrance is not None else None
            )
            result = index.snap(
                location, entrance=entrance, layer=point.layer, road_edge_id=point.road_edge_id,
                surveyed=point.surveyed, anchor_fraction=point.anchor_fraction,
            )
            results.append({
                "access_point_id": point.access_point_id, "road_version": plan.road_version,
                "access_build_version": plan.access_build_version, "point_type": point.point_type,
                "name": point.name, "destination_group": point.destination_group,
                "facility_type": point.facility_type, "source_feature_id": point.source_feature_id,
                "source_object_id": point.source_object_id, "source_version": point.source_version,
                "position_method": point.position_method, "geometry_wkb": to_wkb(point.point),
                "crs": reader.WGS84, **asdict(result),
                "quality_status": "passed" if result.snap_status == "snapped" else "warning",
                "entry_reference": point.entry_reference,
                "is_verified_evacuation_site": point.is_verified_evacuation_site,
                "pipeline_run_id": plan.pipeline_run_id,
            })
        if len({row["access_point_id"] for row in results}) != len(results):
            raise ValueError("access points must have unique source keys")
        return results

    def publish(self, plan: AccessPlan, stage: dict, *, orchestrator_run_id: str) -> dict:
        if plan.config_hash != self.config_hash or stage["build_signature"] != plan.build_signature:
            raise ValueError("access stage does not match the pinned plan")
        previous = self.store.get_meta_row(("meta", "pipeline_runs"), {"pipeline_run_id": plan.pipeline_run_id})
        if previous and previous["status"] in {"succeeded", "succeeded_with_warning", "no_data"}:
            return {"status": "skipped", "access_build_version": plan.access_build_version}
        request = SparkAuditRequest(
            pipeline_run_id=plan.pipeline_run_id, orchestrator_run_id=orchestrator_run_id,
            job_name=JOB, build_signature=plan.build_signature, config_hash=plan.config_hash,
            policy_id=POLICY_ID, algorithm_version=ALGORITHM, input_snapshots=plan.snapshots,
            required_outputs=(OUTPUT,), started_at=datetime.now(UTC), input_object_ids=(plan.source_object_id,),
            build_metadata={
                "road_version": plan.road_version, "access_build_version": plan.access_build_version,
                "routing_aoi_version": plan.routing_aoi_version,
            },
        )
        audit = SparkAudit(self.meta)
        audit.start(request)
        try:
            payload = self.staging.read_existing(plan.staging_key)
            if sha256(payload).hexdigest() != stage["checksum"]:
                raise ValueError("staged access payload checksum mismatch")
            arrow = pq.read_table(pa.BufferReader(payload)).cast(table_schema(ACCESS_POINTS))
            rows = arrow.to_pylist()
            coverage = _coverage(rows)
            missing = sum(row["snap_status"] != "snapped" for row in rows)
            register_datasets(self.meta, self.paths.root, {OUTPUT})
            snapshot_id = None
            if rows:
                output = self.store.ensure_table(ACCESS_POINTS)
                output.overwrite(arrow, overwrite_filter=EqualTo("access_build_version", plan.access_build_version))
                output.refresh()
                snapshot_id = int(output.current_snapshot().snapshot_id)
            quality = quality_record(
                catalog=self.catalog.name, run_id=plan.pipeline_run_id, table_name=OUTPUT,
                rule_id="access_point_snap_coverage", observed=coverage, failed=missing,
                now=datetime.now(UTC), snapshot_id=snapshot_id,
            )
            if snapshot_id:
                quality["sample_uri"] = f"s3://staging/{plan.staging_key}"
                audit.finalize_success(
                    request, (PublishedSnapshot(OUTPUT, snapshot_id, len(rows), 0),), quality_rows=(quality,),
                )
            else:
                audit.finalize_no_data(request, detail="no access points within routing scope", quality_rows=(quality,))
            return {
                "status": "succeeded" if snapshot_id else "no_data",
                "access_build_version": plan.access_build_version, "snapshot_id": snapshot_id,
                "coverage": coverage, "unresolved_count": missing,
            }
        except Exception as error:
            audit.finalize_failure(request, f"access_points_{type(error).__name__.lower()}")
            raise


def build_access_runtime() -> AccessRuntime:
    paths = ProjectPaths.discover()
    settings = LakehouseSettings(_env_file=paths.root / ".env", project_root=paths.root)
    return AccessRuntime(paths, load_polaris_catalog(settings), PyArrowS3ObjectStore.from_settings(settings))
