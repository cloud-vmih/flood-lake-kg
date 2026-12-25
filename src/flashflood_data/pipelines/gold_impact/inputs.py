"""Resolve coherent, audited inputs for a single Gold impact release."""

import json
from datetime import UTC, datetime, timedelta
from itertools import chain, tee

from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.expressions import And, EqualTo, GreaterThan, In, IsNull, LessThanOrEqual, Or

from flashflood_data.pipelines.gold_basin_flood_assessment.models import (
    assessment_scope_id,
    digest,
)
from flashflood_data.pipelines.gold_impact.assessment import ASSESSMENT
from flashflood_data.pipelines.gold_impact.models import ImpactRequest, SimulationImpactRequest
from flashflood_data.pipelines.silver_road_access_points.reader import pinned_rows, table
from flashflood_data.shared.spark.models import PinnedSnapshot

BASINS = "silver.dim_basin"
POPULATION = "silver.population_by_basin"
ROAD_STATUS = "silver.road_status_evidence"
_ASSESSMENT_JOB = "gold_basin_flood_assessment"
_GRAPH_JOB = "kg_graph_sync"
_GRAPH_TABLES = {
    BASINS, "silver.dim_road_edge", "silver.road_basin", "silver.river_crossing",
    "silver.road_edge_travel_profile", "silver.road_access_point",
}
_GRAPH_VERSIONS = (
    "graph_version", "basin_version", "road_version", "routing_aoi_version",
    "routing_profile_version", "access_build_version", "river_version",
)
_SUCCESS = ("succeeded", "succeeded_with_warning")


def _utc(value: datetime | str) -> datetime:
    stamp = datetime.fromisoformat(value) if isinstance(value, str) else value
    if stamp.utcoffset() is None:
        raise ValueError("Impact input timestamps must carry a UTC offset")
    return stamp.astimezone(UTC)


class ImpactInputs:
    def __init__(self, catalog, repository, config):
        self.catalog = catalog
        self.repository = repository
        self.config = config

    def read(self, plan, table_name, *, row_filter=None, selected_fields=None):
        return pinned_rows(
            self.catalog, PinnedSnapshot(table_name, plan["pins"][table_name]),
            row_filter=row_filter, selected_fields=selected_fields,
        ).to_arrow().to_pylist()

    def _runs(self, job, as_of, *, run_id=None, run_ids=()):
        clauses = [EqualTo("job_name", job), In("status", _SUCCESS),
                   LessThanOrEqual("published_at", as_of)]
        if run_id is not None:
            clauses.append(EqualTo("pipeline_run_id", run_id))
        if run_ids:
            clauses.append(In("pipeline_run_id", run_ids))
        try:
            rows = table(self.catalog, "meta.pipeline_runs").scan(
                row_filter=And(*clauses),
                selected_fields=("pipeline_run_id", "published_at", "metrics_json"),
            ).to_arrow().to_pylist()
        except NoSuchTableError:
            return []
        return sorted(rows, key=lambda row: (row["published_at"], row["pipeline_run_id"]), reverse=True)

    def _retained(self, name, snapshot_id):
        try:
            return table(self.catalog, name).snapshot_by_id(snapshot_id) is not None
        except NoSuchTableError:
            return False

    def _output(self, run, metrics, name):
        snapshot_id = metrics.get("output_snapshots", {}).get(name)
        if not snapshot_id or not self._retained(name, snapshot_id):
            return None
        try:
            refs = table(self.catalog, "meta.table_snapshot_ref")
        except NoSuchTableError:
            return None
        return snapshot_id if refs.scan(row_filter=And(
            EqualTo("pipeline_run_id", run["pipeline_run_id"]), EqualTo("table_name", name),
            EqualTo("iceberg_snapshot_id", snapshot_id), EqualTo("role", "output"),
            In("quality_status", ("passed", "warning")),
        )).count() else None

    def _assessments(self, as_of, set_id, target_time, simulation=None):
        candidates = []
        # A simulation's own audit is later than the real infrastructure cutoff.
        audit_time = datetime.now(UTC) if simulation else as_of
        for run in self._runs(_ASSESSMENT_JOB, audit_time, run_id=set_id):
            metrics = json.loads(run["metrics_json"] or "{}")
            meta = metrics.get("build_metadata", {})
            if (meta.get("assessment_set_id") != run["pipeline_run_id"]
                    or meta.get("is_full_scope") is not True or not meta.get("target_time")
                    or meta.get("window_hours", 3) != 3):
                continue
            target = _utc(meta["target_time"])
            if simulation:
                if (meta.get("run_mode") != "simulation"
                        or meta.get("simulation_id") != simulation.simulation_id
                        or meta.get("sequence") != simulation.sequence
                        or meta.get("revision") != simulation.revision
                        or meta.get("graph_version") != simulation.graph_version):
                    continue
            elif (meta.get("run_mode") not in {"operational", "retrospective"}
                  or meta.get("simulation_id") is not None or target > as_of):
                continue
            if target_time is not None and target != target_time:
                continue
            if set_id is None and meta.get("run_mode") != "operational":
                continue
            candidates.append((target, run, metrics, meta))
        candidates.sort(key=lambda item: (item[0], item[1]["published_at"],
                                          item[1]["pipeline_run_id"]), reverse=True)
        for target, run, metrics, meta in candidates:
            set_id = run["pipeline_run_id"]
            pin = self._output(run, metrics, ASSESSMENT)
            if pin is None:
                continue
            rows = self.read({"pins": {ASSESSMENT: pin}}, ASSESSMENT,
                             row_filter=EqualTo("assessment_set_id", set_id))
            if not rows or any(
                row["target_time"] != target or row["as_of_time"] > as_of
                or row["assessment_type"] != "CURRENT" or row["window_hours"] != 3
                or row["run_mode"] != meta.get("run_mode")
                or row.get("simulation_id") != meta.get("simulation_id")
                or (simulation and row["as_of_time"] != as_of)
                or row["spatial_scope_id"] != meta.get("scope_id")
                for row in rows
            ):
                continue
            basin_ids = {row["basin_id"] for row in rows}
            versions = {row["basin_version"] for row in rows}
            if len(basin_ids) != len(rows) or len(versions) != 1 or (simulation and len(rows) != 179):
                continue
            basin_version = versions.pop()
            if assessment_scope_id(basin_version, basin_ids) != meta["scope_id"]:
                continue
            if meta.get("assessment_group") and any(
                row["configuration_id"] != meta.get("configuration_id")
                or row["as_of_time"] != rows[0]["as_of_time"] for row in rows
            ):
                continue
            yield target, set_id, pin, meta, basin_version, basin_ids, rows[0]["as_of_time"]

    def _assessment_windows(self, assessment, as_of):
        target, primary, pin, metadata, basin_version, basin_ids, cutoff = assessment
        group = metadata.get("assessment_group")
        if metadata["run_mode"] == "simulation" or not isinstance(group, dict) or not group.get("id"):
            return []
        sets = group.get("sets", {})
        if (not isinstance(sets, dict) or sets.get("3") != primary
                or any(key not in {"1", "3", "6"} or not isinstance(value, str) or not value
                       for key, value in sets.items())
                or len(sets) != len(set(sets.values()))):
            return []
        extra_set_ids = set(sets.values()) - {primary}
        if not extra_set_ids:
            return []

        verified = {3: primary}
        for run in self._runs(_ASSESSMENT_JOB, as_of, run_ids=sorted(extra_set_ids)):
            metrics = json.loads(run["metrics_json"] or "{}")
            sibling = metrics.get("build_metadata", {})
            set_id = run["pipeline_run_id"]
            hours = sibling.get("window_hours")
            if (hours not in (1, 6) or sets.get(str(hours)) != set_id
                    or sibling.get("assessment_set_id") != set_id
                    or sibling.get("assessment_group") != group
                    or sibling.get("is_full_scope") is not True
                    or sibling.get("simulation_id") is not None
                    or any(sibling.get(field) != metadata.get(field) for field in (
                        "configuration_id", "scope_id", "run_mode",
                    ))
                    or not sibling.get("target_time") or _utc(sibling["target_time"]) != target
                    or self._output(run, metrics, ASSESSMENT) != pin):
                continue
            rows = self.read(
                {"pins": {ASSESSMENT: pin}}, ASSESSMENT,
                row_filter=EqualTo("assessment_set_id", set_id),
                selected_fields=("basin_id", "basin_version", "spatial_scope_id", "window_hours",
                                 "target_time", "as_of_time", "configuration_id",
                                 "run_mode", "assessment_type", "simulation_id"),
            )
            if (len(rows) == len(basin_ids) and {row["basin_id"] for row in rows} == basin_ids
                    and all(row["basin_version"] == basin_version
                            and row["spatial_scope_id"] == metadata["scope_id"]
                            and row["configuration_id"] == metadata["configuration_id"]
                            and row["window_hours"] == hours and row["target_time"] == target
                            and row["as_of_time"] == cutoff and row["run_mode"] == metadata["run_mode"]
                            and row["assessment_type"] == "CURRENT" and row["simulation_id"] is None
                            for row in rows)):
                verified[hours] = set_id
        return [
            {"target_time": target.isoformat(), "window_hours": hours, "assessment_set_id": set_id}
            for hours, set_id in sorted(verified.items())
        ] if len(verified) > 1 else []

    def _graphs(self, as_of, graph_version):
        for row in self._runs(_GRAPH_JOB, as_of, run_id=graph_version):
            metrics = json.loads(row["metrics_json"] or "{}")
            version = row["pipeline_run_id"]
            if metrics.get("graph_version") != version:
                continue
            graph = self.repository.get(version, ready=True)
            if (not graph or graph.get("status") != "READY" or not graph.get("published_at")
                    or _utc(graph["published_at"]) > as_of
                    or graph.get("graph_version") != version
                    or any(not graph.get(key) for key in _GRAPH_VERSIONS)):
                continue
            pins = json.loads(graph["input_snapshot_refs"])
            if pins == metrics.get("input_snapshots") and _GRAPH_TABLES.issubset(pins):
                yield graph, pins

    def _graph_basins(self, graph, pins):
        if not all(self._retained(name, snapshot) for name, snapshot in pins.items()):
            return set()
        rows = self.read({"pins": pins}, BASINS, row_filter=And(
            EqualTo("basin_version", graph["basin_version"]), EqualTo("hydrobasins_level", 12),
        ), selected_fields=("basin_id",))
        keys = {row["basin_id"] for row in rows}
        return keys if len(keys) == len(rows) else set()

    def _population(self, as_of, basin_version):
        for run in self._runs("silver_population", as_of):
            metrics = json.loads(run["metrics_json"] or "{}")
            signature = metrics.get("build_signature")
            snapshot = self._output(run, metrics, POPULATION) if signature else None
            if snapshot is None:
                continue
            rows = self.read({"pins": {POPULATION: snapshot}}, POPULATION, row_filter=And(
                EqualTo("basin_version", basin_version), EqualTo("build_signature", signature),
            ), selected_fields=("population_version",))
            versions = {row["population_version"] for row in rows}
            if len(versions) == 1:
                return snapshot, versions.pop(), signature
        return None, None, None

    def _road_evidence(self, as_of, road_status_time, road_version):
        from flashflood_data.pipelines.gold_impact.road_policy import (
            road_travel_multiplier,
            select_road_evidence,
        )

        for run in self._runs("road_status_ingest", as_of):
            metrics = json.loads(run["metrics_json"] or "{}")
            meta = metrics.get("build_metadata", {})
            match = meta.get("match_version")
            if meta.get("road_version") != road_version or not match:
                continue
            snapshot = self._output(run, metrics, ROAD_STATUS)
            if snapshot is None:
                continue
            rows = self.read({"pins": {ROAD_STATUS: snapshot}}, ROAD_STATUS, row_filter=And(
                EqualTo("road_version", road_version), EqualTo("match_version", match),
                EqualTo("review_status", "matched"), LessThanOrEqual("available_at", as_of),
                Or(IsNull("valid_to"), GreaterThan("valid_to", road_status_time)),
            ))
            facts = []
            for vehicle in sorted(self.config.vehicle_profile_ids):
                effective = select_road_evidence(
                    rows, road_version=road_version, vehicle_profile_id=vehicle, as_of=as_of,
                    road_status_time=road_status_time,
                )
                for (edge, direction), row in sorted(effective.items()):
                    fact = (vehicle, edge, direction, row["evidence_id"], row["match_version"],
                            row["status"], row["valid_from"].isoformat(),
                            row["valid_to"].isoformat() if row["valid_to"] else None)
                    multiplier = road_travel_multiplier(row.get("travel_time_multiplier"))
                    facts.append((*fact, multiplier) if multiplier != 1 else fact)
            # A known future activation or expiry limits how long a live result may be used.
            transitions = [
                value for row in rows if row.get("vehicle_profile_id") in (
                    None, *self.config.vehicle_profile_ids,
                )
                for value in (row["valid_from"], row["valid_to"])
                if value is not None and value > road_status_time
            ]
            return snapshot, match, facts, transitions
        return None, None, [], []

    def _assemble(self, assessment, graph, pins, as_of, road_status_time):
        target, set_id, assessment_pin, meta, basin_version, basin_ids, _ = assessment
        status_time = road_status_time or (target if meta["run_mode"] == "retrospective" else as_of)
        if status_time > as_of:
            raise ValueError("Impact road_status_time must not exceed as_of_time")
        pins = {**pins, ASSESSMENT: assessment_pin}
        pop_pin, pop_version, pop_signature = self._population(as_of, basin_version)
        status_pin, match, evidence, transitions = self._road_evidence(
            as_of, status_time, graph["road_version"],
        )
        if pop_pin is not None:
            pins[POPULATION] = pop_pin
        if status_pin is not None:
            pins[ROAD_STATUS] = status_pin
        target_stamp = target.isoformat()
        road_digest = digest(evidence)
        identity = {
            "scope_id": meta["scope_id"], "run_mode": meta["run_mode"], "product_view": "CURRENT",
            "target_times": [target_stamp], "assessment_set_ids": [set_id],
            **{name: graph[name] for name in _GRAPH_VERSIONS},
            "policy": self.config.fact_config(), "population_build_signature": pop_signature,
            "population_version": pop_version, "road_evidence_digest": road_digest,
        }
        if meta["run_mode"] == "simulation":
            identity.update({key: meta[key] for key in ("simulation_id", "sequence", "revision")})
            identity["as_of_time"] = as_of.isoformat()
        if self.config.publish_assessment_windows and (windows := self._assessment_windows(assessment, as_of)):
            identity["assessment_window_refs"] = windows
        fact_digest = digest(identity)
        deadline = target + timedelta(minutes=self.config.freshness_minutes)
        if meta["run_mode"] == "operational" and transitions:
            deadline = min(deadline, min(transitions))
        identity.pop("policy")
        return {
            **identity,
            "fact_digest": fact_digest, "release_id": f"risk-release-{fact_digest}",
            "as_of_time": as_of.isoformat(), "road_status_time": status_time.isoformat(),
            "freshness_deadline": deadline.isoformat(), "routing_policy_id": self.config.routing_policy_id,
            "road_status_match_version": match, "evidence_ids": sorted({item[3] for item in evidence}),
            "pins": pins, "input_snapshot_refs": [
                {"table_name": name, "iceberg_snapshot_id": snapshot, "role": "input"}
                for name, snapshot in sorted(pins.items())
            ],
            "expected_basin_keys": [[target_stamp, key, basin_version] for key in sorted(basin_ids)],
        }

    def plan(self, request: ImpactRequest | SimulationImpactRequest):
        """Choose newest compatible operational slot, or exactly one explicit audited set."""
        as_of = _utc(request.as_of_time)
        target = _utc(request.target_time) if request.target_time is not None else None
        status_time = _utc(request.road_status_time) if request.road_status_time is not None else None
        graphs = self._graphs(as_of, request.graph_version)
        first_graph = next(graphs, None)
        if first_graph is None:
            if request.assessment_set_id is not None or request.graph_version is not None:
                raise ValueError("no audited READY graph is available at the Impact cutoff")
            return None
        graphs = chain((first_graph,), graphs)
        scopes = {}
        audited_assessment = False
        simulation = request if isinstance(request, SimulationImpactRequest) else None
        for assessment in self._assessments(as_of, request.assessment_set_id, target, simulation):
            audited_assessment = True
            _, _, _, meta, basin_version, basin_ids, _ = assessment
            # Older assessment scopes may reuse the same READY versions without more KG queries.
            graphs, candidates = tee(graphs)
            for graph, pins in candidates:
                if graph["basin_version"] != basin_version or graph["scope_id"] != meta["scope_id"]:
                    continue
                version = graph["graph_version"]
                if meta.get("live_pdir") and version != meta["live_pdir"]["graph_version"]:
                    continue
                if version not in scopes:
                    scopes[version] = self._graph_basins(graph, pins)
                if scopes[version] == basin_ids:
                    return self._assemble(assessment, graph, pins, as_of, status_time)
        if request.assessment_set_id is not None or request.graph_version is not None:
            if not audited_assessment:
                raise ValueError("no audited full-scope CURRENT 3h assessment matches Impact request")
            raise ValueError("no audited READY graph matches the selected Impact assessment scope")
        return None
