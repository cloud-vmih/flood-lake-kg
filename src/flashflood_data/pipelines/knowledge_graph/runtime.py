"""Pin audited Silver inputs and coordinate graph projection and publication."""

import json
import os
from contextlib import contextmanager
from datetime import UTC, datetime

from pyiceberg.expressions import And, EqualTo
from pyiceberg.io.pyarrow import ArrowScan

from flashflood_data.core.lakehouse import LakehouseSettings
from flashflood_data.core.paths import ProjectPaths
from flashflood_data.pipelines.gold_basin_flood_assessment.models import assessment_scope_id
from flashflood_data.pipelines.knowledge_graph import JOB
from flashflood_data.pipelines.knowledge_graph.projection import (
    MAPPING_VERSION,
    canonical,
    identifier,
    project,
)
from flashflood_data.pipelines.knowledge_graph.repository import GraphRepository
from flashflood_data.pipelines.silver_road_access_points.reader import (
    latest_audited_build,
    pinned_rows,
    table,
)
from flashflood_data.pipelines.silver_road_routing_profile.plan import PROFILE_JOB, TERRAIN, TRAVEL
from flashflood_data.shared.metadata.service import MetaRecorder
from flashflood_data.shared.spark.models import PinnedSnapshot
from flashflood_data.storage.iceberg import load_polaris_catalog
from flashflood_data.storage.iceberg_tables import IcebergTableStore

_ROAD_FIELDS = (
    "road_edge_id", "road_version", "crs", "geometry_wkb", "length_m", "from_node_id",
    "to_node_id", "osm_way_id", "highway_class", "oneway", "bridge", "tunnel", "ford", "osm_layer",
)
_ROAD_BASIN_FIELDS = (
    "road_edge_id", "basin_id", "geometry_processing_version", "length_inside_m", "intersection_ratio",
)


class GraphRuntime:
    def __init__(self, catalog, repository):
        self.catalog = catalog
        self.repository = repository
        self.tables = IcebergTableStore(catalog)
        self.meta = MetaRecorder(self.tables)

    def plan(self):
        pins = {}

        def audited(job, *names, road_version=None):
            names = {f"silver.{name}" for name in names}
            run, metadata, refs = latest_audited_build(
                self.catalog, job, {(name, "output") for name in names}, road_version=road_version,
            )
            pins.update({name: refs[name, "output"].snapshot_id for name in names})
            return run, metadata

        _, road = audited("silver_road_network", "dim_road_edge", "road_basin")
        basin_version = road["basin_version"]
        road_version = road["road_version"]
        routing_aoi = road.get("routing_aoi_version")
        if not routing_aoi:
            raise ValueError("KG requires an audited road network with a routing AOI")
        _, basin_meta = audited("silver_basin_topology", "dim_basin", "basin_edge")
        _, crossing = audited("silver_river_crossings", "river_crossing", road_version=road_version)
        access_run, access = audited("silver_road_access_points", "road_access_point", road_version=road_version)
        profile_refs = {(TRAVEL, "output"), (TERRAIN, "input")}
        _, profile, references = latest_audited_build(
            self.catalog, PROFILE_JOB, profile_refs, road_version=road_version,
        )
        pins.update({name: references[(name, role)].snapshot_id for name, role in profile_refs})
        if (
            crossing.get("basin_version") != basin_version
            or crossing.get("routing_aoi_version") != routing_aoi
            or access.get("routing_aoi_version") != routing_aoi
        ):
            raise ValueError("crossings and access points must match the audited routing scope")
        audited("silver_river_network", "dim_river_reach", "river_reach_edge", "river_basin")
        if access.get("settlement_version"):
            wanted = {"silver.dim_settlement", "silver.dim_facility", "silver.facility_basin"}
            for ref in table(self.catalog, "meta.table_snapshot_ref").scan(row_filter=And(
                EqualTo("pipeline_run_id", access_run["pipeline_run_id"]), EqualTo("role", "input"),
            )).to_arrow().to_pylist():
                name = ref["table_name"]
                if name in wanted:
                    snapshot = ref["iceberg_snapshot_id"]
                    if table(self.catalog, name).snapshot_by_id(snapshot) is None:
                        raise ValueError(f"road access catalog snapshot expired for {name}")
                    pins[name] = snapshot
            if not wanted.issubset(pins):
                raise ValueError("road access audit does not reference all settlement and facility snapshots")
        else:
            audited("silver_facilities", "dim_facility", "facility_basin")
        audited("silver_flood_events", "observed_flood_event", "event_basin", "event_evidence")
        audited("flood_event_mentions", "flood_event_mention", "source_document")

        basin_rows = self._read(pins, "dim_basin", basin_version=basin_version,
                                hydrobasins_level=12, fields=("basin_id",))
        basin_ids = [row["basin_id"] for row in basin_rows]
        topology = self._read(pins, "basin_edge", basin_version=basin_version,
                              fields=("topology_version",))
        versions = {row["topology_version"] for row in topology}
        if not basin_ids or len(versions) != 1:
            raise ValueError("KG requires one audited L12 basin topology version for the routing network")
        signature = basin_meta.get("build_signature")
        if signature and f"basin-{signature[:16]}" != basin_version:
            raise ValueError("latest basin topology requires a matching road network build")
        river_version = crossing["river_version"]
        if not self._read(pins, "dim_river_reach", river_version=river_version, fields=("river_reach_id",)):
            raise ValueError("crossings reference an unavailable river version")
        context = {
            "scope_id": assessment_scope_id(basin_version, basin_ids),
            "basin_version": basin_version, "topology_version": versions.pop(),
            "road_version": road_version, "river_version": river_version,
            "routing_aoi_version": routing_aoi,
            "routing_profile_version": profile["routing_profile_version"],
            "access_build_version": access["access_build_version"],
            **({"settlement_version": access["settlement_version"]} if access.get("settlement_version") else {}),
            "mapping_version": MAPPING_VERSION,
        }
        version = "kg-" + identifier(context, pins)
        created_at = max(
            table(self.catalog, name).snapshot_by_id(snapshot).timestamp_ms
            for name, snapshot in pins.items()
        )
        return {
            **context, "graph_version": version, "pipeline_run_id": version,
            "created_at": datetime.fromtimestamp(created_at / 1000, UTC).isoformat(),
            "input_snapshot_refs": canonical(pins),
        }

    def _scan(self, pins, name, *, fields=None, **filters):
        clauses = [EqualTo(field, value) for field, value in filters.items()]
        condition = And(*clauses) if len(clauses) > 1 else next(iter(clauses), None)
        key = f"silver.{name}"
        return pinned_rows(
            self.catalog, PinnedSnapshot(key, pins[key]), row_filter=condition, selected_fields=fields,
        )

    def _read(self, pins, name, **options):
        return self._scan(pins, name, **options).to_arrow().to_pylist()

    def _stream_rows(self, pins, name, **options):
        scan = self._scan(pins, name, **options)
        reader = ArrowScan(scan.table_metadata, scan.io, scan.projection(), scan.row_filter,
                           scan.case_sensitive)
        # ArrowScan prefetches input files. Feed one file at a time during Neo4j writes.
        count = 0
        for task in scan.plan_files():
            for batch in reader.to_record_batches((task,)):
                for offset in range(0, batch.num_rows, 1000):
                    rows = batch.slice(offset, 1000).to_pylist()
                    count += len(rows)
                    yield from rows
        if not count:
            raise ValueError(f"KG requires nonempty rows in silver.{name}")

    def build_projection(self, plan):
        pins = json.loads(plan["input_snapshot_refs"])
        basin = {"basin_version": plan["basin_version"]}
        road = {"road_version": plan["road_version"]}
        river = {"river_version": plan["river_version"]}
        rows = {
            "dim_basin": self._read(pins, "dim_basin", hydrobasins_level=12, **basin),
            "basin_edge": self._read(pins, "basin_edge", topology_version=plan["topology_version"], **basin),
            "dim_river_reach": self._read(pins, "dim_river_reach", **river, fields=(
                "river_reach_id", "river_version", "river_name", "stream_order", "length_km", "osm_way_id",
            )),
            "river_reach_edge": self._read(pins, "river_reach_edge", **river),
            "river_basin": self._read(pins, "river_basin", **river, **basin),
            "river_crossing": self._read(pins, "river_crossing", **road, **river),
            "road_access_point": self._read(pins, "road_access_point", **road,
                                            access_build_version=plan["access_build_version"]),
            "dim_facility": self._read(pins, "dim_facility", is_current=True),
            "facility_basin": self._read(pins, "facility_basin", **basin),
            "observed_flood_event": self._read(pins, "observed_flood_event", is_current=True),
            "event_basin": self._read(pins, "event_basin", **basin),
            "event_evidence": self._read(pins, "event_evidence"),
            "flood_event_mention": self._read(pins, "flood_event_mention", fields=(
                "mention_id", "document_id", "document_version", "evidence_start", "evidence_end",
            )),
            "source_document": self._read(pins, "source_document", fields=(
                "document_id", "document_version", "object_id", "title", "source_url",
            )),
        }
        if plan.get("settlement_version"):
            rows["dim_settlement"] = self._read(pins, "dim_settlement", settlement_version=plan["settlement_version"])
        if any(not rows[name] for name in ("dim_basin", "dim_river_reach")):
            raise ValueError("KG requires nonempty basin and river networks")
        return project(rows, pins, datetime.fromisoformat(plan["created_at"]),
                       topology_version=plan["topology_version"],
                       road_rows=self._stream_rows(pins, "dim_road_edge", **road, fields=_ROAD_FIELDS),
                       road_mappings=lambda: self._stream_rows(
                           pins, "road_basin", **road, **basin, fields=_ROAD_BASIN_FIELDS,
                       ),
                       road_version=plan["road_version"])

    def _run_record(self, plan, run_id, status, *, coverage=None, error=None):
        version = plan["graph_version"]
        existing = self.tables.get_meta_row(("meta", "pipeline_runs"), {"pipeline_run_id": version})
        if existing and existing["status"] in {"succeeded", "succeeded_with_warning"}:
            return existing["published_at"]
        now = datetime.now(UTC)
        published_at = now if status in {"succeeded", "succeeded_with_warning"} else None
        self.meta.record_run({
            "pipeline_run_id": version, "orchestrator_run_id": run_id, "job_name": JOB,
            "config_hash": identifier(MAPPING_VERSION), "retry_count": 0,
            "started_at": existing["started_at"] if existing else now,
            "finished_at": None if status == "running" else now, "published_at": published_at,
            "status": status, "output_row_count": coverage["nodes"] if coverage else None,
            "quality_result_json": canonical(coverage) if coverage else None,
            "metrics_json": canonical({"graph_version": version, "input_snapshots": json.loads(
                plan["input_snapshot_refs"]), "coverage_summary": coverage}), "error_code": error,
        })
        return published_at

    def stage(self, plan, run_id):
        if self.repository.get(plan["graph_version"], ready=True):
            return
        self._run_record(plan, run_id, "running")
        try:
            projection = self.build_projection(plan)
            self.repository.stage(plan, projection)
        except Exception as error:
            self._run_record(plan, run_id, "failed", error=type(error).__name__)
            raise

    def validate(self, plan, run_id):
        version = plan["graph_version"]
        if ready := self.repository.get(version, ready=True):
            return json.loads(ready["coverage_summary"])
        try:
            coverage = self.repository.validate(version)
        except Exception as error:
            self.meta.record_quality(
                pipeline_run_id=version, dataset_id="kg.graph_version", scope_key=version,
                rule_id="kg_projection_integrity", status="failed", check_phase="pre_publish",
                checked_at=datetime.now(UTC),
            )
            self._run_record(plan, run_id, "failed", error=type(error).__name__)
            raise
        return coverage

    def publish(self, plan, coverage, run_id):
        version = plan["graph_version"]
        ready = self.repository.get(version, ready=True)
        if not ready:
            now = datetime.now(UTC)
            self.meta.record_snapshot_refs([
                {"pipeline_run_id": version, "table_name": name, "iceberg_snapshot_id": snapshot,
                 "role": "input", "quality_status": "passed", "created_at": now}
                for name, snapshot in json.loads(plan["input_snapshot_refs"]).items()
            ])
            gaps = coverage["coverage_gaps"]
            self.meta.record_quality(
                pipeline_run_id=version, dataset_id="kg.graph_version", scope_key=version,
                rule_id="kg_projection_integrity", status="passed", check_phase="pre_publish", checked_at=now,
            )
            self.meta.record_quality(
                pipeline_run_id=version, dataset_id="kg.graph_version", scope_key=version,
                rule_id="kg_unresolved_links", severity="warning", status="failed" if gaps else "passed",
                check_phase="pre_publish", checked_at=now, observed_value_json=canonical(gaps),
            )
            status = "succeeded_with_warning" if gaps else "succeeded"
            published_at = self._run_record(plan, run_id, status, coverage=coverage)
            ready = self.repository.publish(version, published_at)
        return {**plan, "status": ready["status"], "published_at": ready["published_at"],
                "coverage_summary": coverage}


@contextmanager
def graph_runtime():
    from neo4j import GraphDatabase

    paths = ProjectPaths.discover()
    settings = LakehouseSettings(_env_file=paths.root / ".env", project_root=paths.root)
    uri = os.getenv("NEO4J_URI", "bolt://127.0.0.1:7687")
    password = os.environ["NEO4J_PASSWORD"]
    with GraphDatabase.driver(uri, auth=("neo4j", password)) as driver:
        yield GraphRuntime(load_polaris_catalog(settings), GraphRepository(driver))
