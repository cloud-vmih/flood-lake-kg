"""Compute release-scoped impacts and carry durable artifacts between Airflow tasks."""

import gzip
import json
import os
import re
from contextlib import contextmanager
from datetime import datetime
from hashlib import file_digest
from io import TextIOWrapper
from pathlib import Path
from tempfile import TemporaryDirectory

from pyiceberg.expressions import And, EqualTo, In

from flashflood_data.core.lakehouse import LakehouseSettings
from flashflood_data.core.paths import ProjectPaths
from flashflood_data.pipelines.gold_impact.accessibility import build_accessibility
from flashflood_data.pipelines.gold_impact.assessment import (
    ASSESSMENT,
    DECISION_FIELDS,
    current_assessment,
)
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


def _json_value(value):
    if isinstance(value, datetime):
        return value.isoformat()
    raise TypeError(f"Unsupported Gold Impact artifact value: {type(value).__name__}")


class ImpactArtifacts:
    """Content-addressed staging documents kept outside the Airflow metadata database."""

    def __init__(self, store):
        self.store = store

    def write(self, release_id, kind, document):
        with TemporaryDirectory(prefix="impact-") as directory:
            path = Path(directory) / "document.json.gz"
            with (
                path.open("wb") as file,
                gzip.GzipFile(fileobj=file, mode="wb", mtime=0) as stream,
                TextIOWrapper(stream, encoding="utf-8") as text,
            ):
                json.dump(document, text, default=_json_value, separators=(",", ":"),
                          sort_keys=True, allow_nan=False)
            with path.open("rb") as file:
                checksum = file_digest(file, "sha256").hexdigest()
            key = f"staging/gold/impact/{release_id}/{kind}-{checksum}.json.gz"
            if not self.store.exists(key):
                self.store.upload(path, key, {})
            if self.store.sha256(key) != checksum:
                raise ValueError("Gold Impact staging checksum does not match")
        return {"release_id": release_id, "artifact_key": key, "sha256": checksum}

    def read(self, reference, kind):
        release_id, checksum = reference["release_id"], reference["sha256"]
        if not re.fullmatch(r"[a-z0-9-]+", release_id) or not re.fullmatch(r"[0-9a-f]{64}", checksum):
            raise ValueError("Invalid Gold Impact staging reference")
        key = f"staging/gold/impact/{release_id}/{kind}-{checksum}.json.gz"
        if reference["artifact_key"] != key:
            raise ValueError("Gold Impact staging reference does not match its stage")
        with TemporaryDirectory(prefix="impact-") as directory:
            path = Path(directory) / "document.json.gz"
            self.store.download(key, path)
            with path.open("rb") as file:
                if file_digest(file, "sha256").hexdigest() != checksum:
                    raise ValueError("Gold Impact staging checksum does not match")
            with gzip.open(path, mode="rt", encoding="utf-8") as text:
                return json.load(text)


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
    def __init__(self, inputs, publisher, store, config):
        self.inputs = inputs
        self.publisher = publisher
        self.artifacts = ImpactArtifacts(store)
        self.config = config

    def plan(self, request: ImpactRequest, *, skip_published: bool):
        selected = self.inputs.plan(request)
        if selected is None:
            return None
        plan = ReleaseInputs.model_validate(selected)
        if skip_published and self.publisher.get_release(plan.release_id) is not None:
            return None
        return self.artifacts.write(plan.release_id, "plan", {
            **plan.model_dump(mode="json"), "impact_config": self.config.fact_config(),
        })

    def _read_plan(self, reference):
        document = self.artifacts.read(reference, "plan")
        plan = ReleaseInputs.model_validate(document)
        if plan.release_id != reference["release_id"]:
            raise ValueError("Gold Impact plan does not match its release")
        return plan, document

    def compute(self, plan_ref):
        plan, document = self._read_plan(plan_ref)
        if self.publisher.get_release(plan.release_id) is not None:
            return {"plan": plan_ref, "existing": True}
        outputs, coverage = self.calculate(plan, document)
        computed = self.artifacts.write(plan.release_id, "computed", {
            "plan_sha256": plan_ref["sha256"], "outputs": outputs, "coverage": coverage,
        })
        return {"plan": plan_ref, "computed": computed}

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
        gaps = json.loads(graph["coverage_summary"]).get("coverage_gaps", {})
        source_coverage = {
            "facility": {"silver.dim_facility", "silver.facility_basin"} <= doc_pins.keys()
            and not gaps.get("missing_endpoint_located_in"),
            "crossing": CROSSINGS in doc_pins and not gaps.get("missing_endpoint_on_road"),
            "road": "silver.road_basin" in doc_pins
            and not (gaps.get("road_missing_basin_mapping") or gaps.get("missing_endpoint_intersects")),
        }
        road_filter = EqualTo("road_version", plan.road_version)
        basin_filter = EqualTo("basin_version", plan.basin_version)
        assessment = [
            current_assessment(
                row, allow_experimental_routing=policy.routing_policy_id == EXPERIMENTAL_BASIN_EXCLUSION,
            )
            for row in read(document, ASSESSMENT, row_filter=In(
                "assessment_set_id", plan.assessment_set_ids,
            ), selected_fields=DECISION_FIELDS)
        ]
        basin_ids = sorted({key[1] for key in plan.expected_basin_keys})
        basin_shapes = _geometry_by_id(read(document, BASINS, row_filter=basin_filter,
            selected_fields=("basin_id", "geometry_wkb", "crs")), "basin_id")
        crossing_filter = And(road_filter, EqualTo("river_version", document["river_version"]))
        crossing_shapes = _geometry_by_id(read(document, CROSSINGS, row_filter=crossing_filter,
            selected_fields=("crossing_id", "geometry_wkb", "crs")), "crossing_id")
        road_rows = read(document, ROAD, row_filter=road_filter, selected_fields=(
            "road_edge_id", "from_node_id", "to_node_id", "length_m", "oneway",
        ))
        access_rows = read(document, ACCESS, row_filter=And(
            road_filter, EqualTo("access_build_version", plan.access_build_version),
        ))
        if not road_rows or not access_rows:
            raise ValueError("Pinned Gold Impact road network or access points are empty")
        road_ids = sorted(row["road_edge_id"] for row in road_rows)
        road_context = _batched_query(
            lambda keys: kg.road_context(plan.graph_version, keys, road_version=plan.road_version),
            road_ids, self.config.kg_batch_size,
        )
        population = []
        if POPULATION in doc_pins:
            population = read(document, POPULATION, row_filter=And(
                basin_filter, EqualTo("population_version", document["population_version"]),
                EqualTo("build_signature", document["population_build_signature"]),
            ))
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
            flagged = sorted(row["basin_id"] for row in target_rows
                             if classify_assessment(row) == "POTENTIAL_EXPOSURE")
            downstream_review = sorted(row["basin_id"] for row in target_rows
                                       if row["priority_level"] == "PRIORITY_REVIEW")
            related = _batched_query(
                lambda keys: kg.related_entities(plan.graph_version, keys),
                flagged, self.config.kg_batch_size,
            )
            downstream = _batched_query(
                lambda keys: kg.downstream_entities(
                    plan.graph_version, keys, policy.downstream_max_hops,
                ),
                downstream_review, self.config.kg_batch_size,
            )
            outputs[BASIN_IMPACT].extend(build_basin_impacts(
                release_id=plan.release_id, target_time=target, basin_version=plan.basin_version,
                basin_ids=basin_ids, assessments=target_rows, related=related, downstream=downstream,
                population=population, graph_version=plan.graph_version, input_snapshots=doc_pins,
                method_version=policy.method_version, basin_geometries=basin_shapes,
                crossing_geometries=crossing_shapes, source_coverage=source_coverage,
            ))
            for vehicle in policy.vehicle_profile_ids:
                profiles = read(document, PROFILE, row_filter=And(
                    road_filter, EqualTo("routing_profile_version", plan.routing_profile_version),
                    EqualTo("vehicle_profile_id", vehicle),
                ), selected_fields=("road_edge_id", "direction", "access_status",
                                    "base_travel_time_s", "adjusted_travel_time_s"))
                if not profiles:
                    raise ValueError(f"Pinned Gold Impact road profile has no rows for {vehicle}")
                roads = tuple(make_roads(road_rows, profiles))
                selected = select_road_evidence(
                    evidence, road_version=plan.road_version, vehicle_profile_id=vehicle,
                    as_of=plan.as_of_time, road_status_time=plan.road_status_time,
                )
                impact = build_road_impacts(
                    release_id=plan.release_id, target_time=target, road_version=plan.road_version,
                    vehicle_profile_id=vehicle, roads=roads, road_context=road_context,
                    assessments=target_rows, selected_evidence=selected, graph_version=plan.graph_version,
                    input_snapshots=doc_pins, routing_policy_id=plan.routing_policy_id,
                    avoid_levels=policy.avoid_levels,
                )
                outputs[ROAD_IMPACT].extend(impact.rows)
                outputs[ACCESSIBILITY].extend(build_accessibility(
                    release_id=plan.release_id, target_time=target, vehicle_profile_id=vehicle,
                    roads=roads, access_rows=access_rows, impact=impact,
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
        if self.publisher.get_release(plan.release_id) is not None:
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
        manifest = self.publisher.get_release(plan.release_id)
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
        )
