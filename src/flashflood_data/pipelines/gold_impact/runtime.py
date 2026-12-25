"""Compute release-scoped impacts and carry durable artifacts between Airflow tasks."""

import json
import logging
import os
from contextlib import contextmanager
from hashlib import sha256
from pathlib import Path
from resource import RUSAGE_SELF, getrusage
from tempfile import TemporaryDirectory
from time import perf_counter

from pyiceberg.expressions import And, EqualTo, In

from flashflood_data.core.lakehouse import LakehouseSettings
from flashflood_data.core.paths import ProjectPaths
from flashflood_data.pipelines.gold_impact.accessibility import build_accessibility, prepare_network
from flashflood_data.pipelines.gold_impact.artifacts import (
    ImpactArtifacts,
    read_gzip_document,
    write_gzip_document,
)
from flashflood_data.pipelines.gold_impact.assessment import (
    ASSESSMENT,
    DECISION_FIELDS,
    current_assessment,
)
from flashflood_data.pipelines.gold_impact.checkpoints import ImpactCheckpoints, file_sha256
from flashflood_data.pipelines.gold_impact.exposure import build_basin_impacts, classify_assessment
from flashflood_data.pipelines.gold_impact.inputs import ImpactInputs
from flashflood_data.pipelines.gold_impact.models import (
    ACCESSIBILITY,
    BASIN_IMPACT,
    MANIFEST,
    OUTPUT_TABLES,
    QUALITY_PATH,
    ROAD_IMPACT,
    ImpactConfig,
    ImpactRequest,
    ReleaseInputs,
    ReleaseManifest,
    SimulationImpactRequest,
    load_impact_config,
)
from flashflood_data.pipelines.gold_impact.publish import ImpactPublisher
from flashflood_data.pipelines.gold_impact.road_policy import (
    build_road_impacts,
    select_road_evidence,
)
from flashflood_data.pipelines.gold_road_accessibility.runtime import make_roads
from flashflood_data.pipelines.knowledge_graph.repository import GraphRepository
from flashflood_data.shared.metadata.registry import load_dataset_registry
from flashflood_data.shared.quality import load_quality_policy
from flashflood_data.shared.routing_policy import EXPERIMENTAL_BASIN_EXCLUSION
from flashflood_data.storage.iceberg import load_polaris_catalog
from flashflood_data.storage.object_store import PyArrowS3ObjectStore

BASINS = "silver.dim_basin"
ROAD = "silver.dim_road_edge"
PROFILE = "silver.road_edge_travel_profile"
ACCESS = "silver.road_access_point"
CROSSINGS = "silver.river_crossing"
POPULATION = "silver.population_by_basin"
ROAD_STATUS = "silver.road_status_evidence"
_LOG = logging.getLogger(__name__)


@contextmanager
def _timed_phase(release_id, phase):
    start = perf_counter()
    try:
        yield
    finally:
        _LOG.info(
            "impact_compute_phase release_id=%s phase=%s seconds=%.2f peak_rss_mib=%.1f",
            release_id, phase, perf_counter() - start, getrusage(RUSAGE_SELF).ru_maxrss / 1024,
        )


def _geometry_by_id(rows, field):
    geometries = {}
    for row in rows:
        if row["crs"] not in {"EPSG:4326", "OGC:CRS84"}:
            raise ValueError(f"Gold Impact expects geographic WGS84 geometry for {field}")
        geometries[str(row[field])] = row["geometry_wkb"]
    return geometries


def _batched_query(query, ids, size):
    return [row for index in range(0, len(ids), size) for row in query(ids[index:index + size])]


class ImpactRuntime:
    def __init__(self, inputs, publisher, store, config, *, checkpoints=None):
        self.inputs = inputs
        self.publisher = publisher
        self.artifacts = ImpactArtifacts(store)
        self.config = config
        self.checkpoints = checkpoints
        self.routing_cache = None

    def plan(self, request: ImpactRequest | SimulationImpactRequest, *, skip_published: bool):
        selected = self.inputs.plan(request)
        if selected is None:
            return None
        plan = ReleaseInputs.model_validate(selected)
        if skip_published and self.publisher.get_release(plan.release_id, simulation_id=plan.simulation_id) is not None:
            return None
        document = plan.model_dump(mode="json")
        if plan.assessment_window_refs is None:
            document.pop("assessment_window_refs")
        return self.artifacts.write(plan.release_id, "plan", {
            **document, "impact_config": self.config.fact_config(),
        })

    def _read_plan(self, reference):
        document = self.artifacts.read(reference, "plan")
        plan = ReleaseInputs.model_validate(document)
        if plan.simulation_id:
            from flashflood_data.live.simulation_dispatch import gold_enabled

            if not gold_enabled():
                raise ValueError("Gold simulation is disabled")
            if not self.inputs.repository.get(plan.graph_version, ready=True):
                raise ValueError("Pinned Gold Impact graph is no longer READY")
        if plan.release_id != reference["release_id"]:
            raise ValueError("Gold Impact plan does not match its release")
        return plan, document

    def compute(self, plan_ref):
        plan, document = self._read_plan(plan_ref)
        if self.publisher.get_release(plan.release_id, simulation_id=plan.simulation_id) is not None:
            return {"plan": plan_ref, "existing": True}
        computed = self._computed_artifact(plan_ref, plan, document)
        return {"plan": plan_ref, "computed": computed}

    def _computed_artifact(self, plan_ref, plan, document):
        key = f"{plan.release_id}:{plan_ref['sha256']}"
        cached = self.checkpoints.find("computed", key) if self.checkpoints else None
        if cached:
            if not self.inputs.repository.get(plan.graph_version, ready=True):
                raise ValueError("Pinned Gold Impact graph is no longer READY")
            _LOG.info("impact_checkpoint_hit kind=computed release_id=%s", plan.release_id)
            with _timed_phase(plan.release_id, "computed_artifact_retry"):
                return self.artifacts.publish_file(plan.release_id, "computed", *cached)

        outputs, coverage = self.calculate(plan, document)
        with TemporaryDirectory(prefix="impact-") as directory:
            local = Path(directory) / "document.json.gz"
            with _timed_phase(plan.release_id, "computed_encode"):
                write_gzip_document(local, {
                    "plan_sha256": plan_ref["sha256"], "outputs": outputs, "coverage": coverage,
                })
                checksum = file_sha256(local)
                if self.checkpoints:
                    self.checkpoints.remember("computed", key, local, checksum)
            del outputs, coverage
            with _timed_phase(plan.release_id, "computed_upload"):
                return self.artifacts.publish_file(plan.release_id, "computed", local, checksum)

    def _road_context(self, plan, snapshot, road_ids):
        # The graph is immutable once READY. The road input snapshot fixes the queried edge set.
        edge_digest = sha256("\n".join(road_ids).encode()).hexdigest()
        key = f"{plan.graph_version}:{plan.road_version}:{snapshot}:{edge_digest}"
        cached = self.checkpoints.find("road_context", key) if self.checkpoints else None
        if cached:
            try:
                rows = read_gzip_document(cached[0])
            except (ValueError, OSError, EOFError):
                _LOG.warning("impact_road_context_cache_unreadable graph_version=%s", plan.graph_version)
            else:
                _LOG.info("impact_checkpoint_hit kind=road_context graph_version=%s rows=%s",
                          plan.graph_version, len(rows))
                return rows
        rows = _batched_query(
            lambda keys: self.inputs.repository.road_context(
                plan.graph_version, keys, road_version=plan.road_version,
            ),
            road_ids, self.config.kg_batch_size,
        )
        if self.checkpoints:
            try:
                with TemporaryDirectory(prefix="impact-road-context-") as directory:
                    local = Path(directory) / "document.json.gz"
                    write_gzip_document(local, rows)
                    self.checkpoints.remember("road_context", key, local, file_sha256(local))
            except OSError:
                _LOG.warning("impact_road_context_cache_not_saved graph_version=%s", plan.graph_version)
        return rows

    def exposure_context(self, graph, document, doc_pins, basin_version, road_version):
        read = self.inputs.read
        gaps = json.loads(graph["coverage_summary"]).get("coverage_gaps", {})
        source_coverage = {
            "facility": {"silver.dim_facility", "silver.facility_basin"} <= doc_pins.keys()
            and not gaps.get("missing_endpoint_located_in"),
            "crossing": CROSSINGS in doc_pins and not gaps.get("missing_endpoint_on_road"),
            "road": "silver.road_basin" in doc_pins
            and not (gaps.get("road_missing_basin_mapping") or gaps.get("missing_endpoint_intersects")),
        }
        road_filter = EqualTo("road_version", road_version)
        basin_filter = EqualTo("basin_version", basin_version)
        basin_shapes = _geometry_by_id(read(document, BASINS, row_filter=basin_filter,
            selected_fields=("basin_id", "geometry_wkb", "crs")), "basin_id")
        crossing_filter = And(road_filter, EqualTo("river_version", document["river_version"]))
        crossing_shapes = _geometry_by_id(read(document, CROSSINGS, row_filter=crossing_filter,
            selected_fields=("crossing_id", "geometry_wkb", "crs")), "crossing_id")
        population = []
        if POPULATION in doc_pins:
            population = read(document, POPULATION, row_filter=And(
                basin_filter, EqualTo("population_version", document["population_version"]),
                EqualTo("build_signature", document["population_build_signature"]),
            ))
        return basin_shapes, crossing_shapes, population, source_coverage

    def basin_impacts(self, context, policy, graph_version, basin_version, target_rows, doc_pins,
                      *, release_id=None):
        basin_shapes, crossing_shapes, population, source_coverage = context
        basin_ids = sorted(row["basin_id"] for row in target_rows)
        target = target_rows[0]["target_time"]
        kg = self.inputs.repository
        flagged = sorted(row["basin_id"] for row in target_rows
                         if classify_assessment(row) == "POTENTIAL_EXPOSURE")
        downstream_review = sorted(row["basin_id"] for row in target_rows
                                   if row["priority_level"] == "PRIORITY_REVIEW")
        related = _batched_query(
            lambda keys: kg.related_entities(graph_version, keys),
            flagged, self.config.kg_batch_size,
        )
        downstream = _batched_query(
            lambda keys: kg.downstream_entities(
                graph_version, keys, policy.downstream_max_hops,
            ),
            downstream_review, self.config.kg_batch_size,
        )
        return build_basin_impacts(
            release_id=release_id, target_time=target, basin_version=basin_version,
            basin_ids=basin_ids, assessments=target_rows, related=related, downstream=downstream,
            population=population, graph_version=graph_version, input_snapshots=doc_pins,
            method_version=policy.method_version, basin_geometries=basin_shapes,
            crossing_geometries=crossing_shapes, source_coverage=source_coverage,
        )

    def calculate(self, plan, document):
        policy = ImpactConfig.model_validate(document["impact_config"])
        if policy.routing_policy_id != plan.routing_policy_id:
            raise ValueError("Gold Impact routing configuration differs from the planned policy")
        read = self.inputs.read
        kg = self.inputs.repository
        graph = kg.get(plan.graph_version, ready=True)
        if graph is None:
            raise ValueError("Pinned Gold Impact graph is no longer READY")
        doc_pins = {ref.table_name: ref.iceberg_snapshot_id for ref in plan.input_snapshot_refs}
        road_filter = EqualTo("road_version", plan.road_version)
        simulation = document if plan.simulation_id else None
        fields = (*DECISION_FIELDS, "run_mode", "simulation_id") if simulation else DECISION_FIELDS
        assessment = [
            current_assessment(
                row, allow_experimental_routing=policy.routing_policy_id == EXPERIMENTAL_BASIN_EXCLUSION,
                simulation=simulation,
            )
            for row in read(document, ASSESSMENT, row_filter=In(
                "assessment_set_id", plan.assessment_set_ids,
            ), selected_fields=fields)
        ]
        basin_ids = sorted({key[1] for key in plan.expected_basin_keys})
        context = self.exposure_context(graph, document, doc_pins, plan.basin_version, plan.road_version)
        road_rows = read(document, ROAD, row_filter=road_filter, selected_fields=(
            "road_edge_id", "from_node_id", "to_node_id", "length_m", "oneway",
        ))
        access_rows = read(document, ACCESS, row_filter=And(
            road_filter, EqualTo("access_build_version", plan.access_build_version),
        ))
        if not road_rows or not access_rows:
            raise ValueError("Pinned Gold Impact road network or access points are empty")
        road_ids = sorted(row["road_edge_id"] for row in road_rows)
        with _timed_phase(plan.release_id, "kg_road_context"):
            road_context = self._road_context(plan, doc_pins[ROAD], road_ids)
        evidence = []
        if document.get("evidence_ids"):
            evidence = read(document, ROAD_STATUS, row_filter=And(
                road_filter, EqualTo("match_version", document["road_status_match_version"]),
                In("evidence_id", document["evidence_ids"]),
            ))
            if {row["evidence_id"] for row in evidence} != set(document["evidence_ids"]):
                raise ValueError("Pinned Gold Impact road evidence does not match the selected facts")

        outputs = {name: [] for name in OUTPUT_TABLES}
        coverage = {"coverage_summary": {"by_target_profile": []},
                    "graph_keys": [], "covered_keys": []}
        for target in plan.target_times:
            target_rows = [row for row in assessment if row["target_time"] == target]
            if (
                len(target_rows) != len(basin_ids)
                or {row["basin_id"] for row in target_rows} != set(basin_ids)
                or any(row["basin_version"] != plan.basin_version for row in target_rows)
            ):
                raise ValueError("Pinned Gold assessment does not cover the release basin scope")
            outputs[BASIN_IMPACT].extend(self.basin_impacts(
                context, policy, plan.graph_version, plan.basin_version, target_rows, doc_pins,
                release_id=plan.release_id,
            ))
            for vehicle in policy.vehicle_profile_ids:
                def load_roads(vehicle=vehicle):
                    profiles = read(document, PROFILE, row_filter=And(
                        road_filter, EqualTo("routing_profile_version", plan.routing_profile_version),
                        EqualTo("vehicle_profile_id", vehicle),
                    ), selected_fields=("road_edge_id", "direction", "access_status",
                                        "base_travel_time_s", "adjusted_travel_time_s"))
                    if not profiles:
                        raise ValueError(f"Pinned Gold Impact road profile has no rows for {vehicle}")
                    return tuple(make_roads(road_rows, profiles))
                prepared = None
                if self.routing_cache is not None:
                    cache_key = (
                        plan.graph_version, plan.road_version, plan.routing_profile_version,
                        plan.access_build_version, vehicle, tuple(policy.destination_groups),
                        policy.comparison_metric, doc_pins[ROAD], doc_pins[PROFILE], doc_pins[ACCESS],
                    )
                    prepared = self.routing_cache.get(cache_key, lambda: prepare_network(
                        load_roads(), access_rows, policy.destination_groups,
                    ))
                roads = prepared.roads if prepared else load_roads()
                selected = select_road_evidence(
                    evidence, road_version=plan.road_version, vehicle_profile_id=vehicle,
                    as_of=plan.as_of_time, road_status_time=plan.road_status_time,
                )
                with _timed_phase(plan.release_id, "road_policy"):
                    impact = build_road_impacts(
                        release_id=plan.release_id, target_time=target, road_version=plan.road_version,
                        vehicle_profile_id=vehicle, roads=roads, road_context=road_context,
                        assessments=target_rows, selected_evidence=selected, graph_version=plan.graph_version,
                        input_snapshots=doc_pins, routing_policy_id=plan.routing_policy_id,
                        avoid_levels=policy.avoid_levels,
                    )
                if len(plan.target_times) == len(policy.vehicle_profile_ids) == 1:
                    # The pinned Neo4j context is no longer needed while routing allocates its graph.
                    del road_context, road_rows
                outputs[ROAD_IMPACT].extend(impact.rows)
                with _timed_phase(plan.release_id, "accessibility"):
                    outputs[ACCESSIBILITY].extend(build_accessibility(
                        release_id=plan.release_id, target_time=target, vehicle_profile_id=vehicle,
                        roads=roads, access_rows=access_rows, impact=impact, prepared=prepared,
                        destination_groups=policy.destination_groups,
                        comparison_metric=policy.comparison_metric,
                        access_build_version=plan.access_build_version, input_snapshots=doc_pins,
                    ))
                for field in ("graph_keys", "covered_keys"):
                    coverage[field].extend(sorted(getattr(impact, field)))
                coverage["coverage_summary"]["by_target_profile"].append({
                    **impact.summary, "target_time": target, "vehicle_profile_id": vehicle,
                })
        return outputs, coverage

    def commit(self, result, *, orchestrator_run_id):
        plan_ref = result["plan"]
        plan, document = self._read_plan(plan_ref)
        if self.publisher.get_release(plan.release_id, simulation_id=plan.simulation_id) is not None:
            return {"plan": plan_ref, "existing": True}
        computed = self.artifacts.read(result["computed"], "computed")
        if computed["plan_sha256"] != plan_ref["sha256"]:
            raise ValueError("Gold Impact computed artifact does not match its plan")
        receipt = self.publisher.commit_impacts(
            document, computed["outputs"], computed["coverage"],
            orchestrator_run_id=orchestrator_run_id,
        )
        return {"plan": plan_ref, "receipt": receipt}

    def publish(self, result):
        plan, document = self._read_plan(result["plan"])
        manifest = self.publisher.get_release(plan.release_id, simulation_id=plan.simulation_id)
        if manifest is None:
            manifest = self.publisher.publish_release(document, result["receipt"])
        return ReleaseManifest.model_validate(manifest).model_dump(mode="json")


@contextmanager
def impact_runtime():
    from neo4j import GraphDatabase

    root = ProjectPaths.discover().root
    settings = LakehouseSettings(_env_file=root / ".env", project_root=root)
    config = load_impact_config(root)
    catalog = load_polaris_catalog(settings)
    store = PyArrowS3ObjectStore.from_settings(settings)
    policy = load_quality_policy(root / QUALITY_PATH)
    if policy.layer != "gold" or policy.policy_name != config.policy_id:
        raise ValueError("Gold Impact configuration and DQ policy do not match")
    registry = [row for row in load_dataset_registry(
        root / "config/shared/metadata.yaml", catalog_name=catalog.name,
    ) if row["dataset_id"].split(".", 1)[1] in {*OUTPUT_TABLES, MANIFEST}]
    uri = os.getenv("NEO4J_URI", "bolt://127.0.0.1:7687")
    with GraphDatabase.driver(uri, auth=("neo4j", os.environ["NEO4J_PASSWORD"])) as driver:
        repository = GraphRepository(driver, batch_size=config.kg_batch_size)
        yield ImpactRuntime(
            ImpactInputs(catalog, repository, config),
            ImpactPublisher(catalog, store, policy, registry_rows=registry),
            store, config,
            checkpoints=ImpactCheckpoints(Path(os.getenv(
                "FLASHFLOOD_IMPACT_CACHE_DIR", "/tmp/flashflood-gold-impact",
            ))),
        )
