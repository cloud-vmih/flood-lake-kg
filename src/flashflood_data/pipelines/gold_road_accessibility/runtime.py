"""Resolve version-compatible road artifacts and commit one audited scenario."""

import hashlib
import json
from datetime import UTC, datetime
from typing import Literal

import pyarrow as pa
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, model_validator
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.expressions import And, EqualTo, In

from flashflood_data.core.lakehouse import LakehouseSettings
from flashflood_data.pipelines.gold_road_accessibility.scenario import (
    basin_risks,
    build_conditions,
    evaluate_accessibility,
    route_policy,
)
from flashflood_data.serving.routing.graph import AccessPoint, Network, Road
from flashflood_data.shared.metadata.registry import load_dataset_registry
from flashflood_data.shared.metadata.service import MetaRecorder
from flashflood_data.shared.spark.audit import SparkAudit, SparkAuditRequest
from flashflood_data.shared.spark.models import PinnedSnapshot, PublishedSnapshot
from flashflood_data.storage.iceberg import load_polaris_catalog, require_snapshot
from flashflood_data.storage.iceberg_schemas import table_schema
from flashflood_data.storage.iceberg_tables import IcebergTableStore

JOB = "gold_road_accessibility"
POLICY = "road-accessibility-v1"
ROAD, BASIN = "silver.dim_road_edge", "silver.road_basin"
PROFILE, TERRAIN, ACCESS = (
    "silver.road_edge_travel_profile", "silver.road_edge_terrain", "silver.road_access_point",
)
STATUS, CROSSING = "silver.road_status_evidence", "silver.river_crossing"
ASSESSMENT = "gold.basin_flood_assessment"
SCENARIO, DISRUPTION, REACHABILITY = (
    "gold.road_scenario", "gold.road_disruption_scenario", "gold.settlement_accessibility",
)
_SUCCESS = ("succeeded", "succeeded_with_warning")
_GROUPS = ("healthcare", "shelter", "evacuation_verified")


def _digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def _table_id(name):
    namespace, table = name.split(".", 1)
    return namespace, table


class ScenarioRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    mode: Literal["live", "scenario", "operational_replay", "retrospective"] = "scenario"
    as_of: AwareDatetime = Field(default_factory=lambda: datetime.now(UTC))
    target: AwareDatetime | None = None
    road_version: str | None = None
    routing_profile_version: str | None = None
    access_build_version: str | None = None
    assessment_set_id: str | None = None
    assessment_target: AwareDatetime | None = None
    status_pipeline_run_id: str | None = None
    status_snapshot_id: int | None = Field(default=None, gt=0)
    status_match_version: str | None = None
    vehicle_profile_id: str = "car"
    crossing_ids: tuple[str, ...] = ()
    close_edge_ids: tuple[str, ...] = ()
    risk_factor: float = Field(default=2.0, ge=0, le=100)
    unknown_risk_weight: float = Field(default=0.75, ge=0, le=1)
    # Set when operational evidence has been explicitly accepted for shelter routing.
    allow_tagged_shelters: bool = False

    @model_validator(mode="after")
    def validate_mode(self):
        if self.mode == "live" and (self.crossing_ids or self.close_edge_ids):
            raise ValueError("live mode cannot close an edge from a hypothetical request")
        if self.assessment_target and self.assessment_target > (self.target or self.as_of):
            raise ValueError("assessment target cannot follow the route target")
        if not self.vehicle_profile_id.strip():
            raise ValueError("routing needs a vehicle profile")
        return self


def _direction_status(profile, *, default_allowed):
    if profile is None:
        return default_allowed, True, None
    status = profile["access_status"]
    seconds = profile.get("adjusted_travel_time_s")
    if seconds is None:
        seconds = profile.get("base_travel_time_s")
    allowed = default_allowed if status == "unknown" else status == "allowed"
    return allowed, status == "unknown", seconds


def make_roads(road_rows, profiles):
    by_arc = {}
    for row in profiles:
        key = row["road_edge_id"], row["direction"]
        if key in by_arc:
            raise ValueError("duplicate direction profile in selected road version")
        by_arc[key] = row
    for row in road_rows:
        key = row["road_edge_id"]
        fwd = _direction_status(by_arc.get((key, "forward")), default_allowed=True)
        rev = _direction_status(by_arc.get((key, "reverse")), default_allowed=not row["oneway"])
        yield Road(
            key, row["from_node_id"], row["to_node_id"], row["length_m"],
            forward_seconds=fwd[2], reverse_seconds=rev[2],
            forward_allowed=fwd[0], reverse_allowed=rev[0], geometry_wkb=row.get("geometry_wkb"),
            forward_unknown=fwd[1], reverse_unknown=rev[1],
            surface=row.get("surface"),
        )


def point_ref(row):
    if row["snap_status"] != "snapped" and not (
        row["point_type"] == "external_gateway" and row["snap_status"] == "unverified_gateway"
    ):
        return AccessPoint(row["access_point_id"], None, None)
    return AccessPoint(row["access_point_id"], row["road_edge_id"], row["edge_fraction"])


class RoadScenarioRuntime:
    def __init__(self, settings, catalog=None):
        self.settings = settings
        self.catalog = catalog or load_polaris_catalog(settings)
        self.store = IcebergTableStore(self.catalog)
        self.meta = MetaRecorder(self.store)
        self.audit = SparkAudit(self.meta)

    def rows(self, pin, expression=None, fields=None):
        table = self.catalog.load_table(_table_id(pin.table))
        require_snapshot(table, pin.snapshot_id, pin.table)
        options = {}
        if fields is not None:
            options["selected_fields"] = fields
        if expression is not None:
            options["row_filter"] = expression
        return table.scan(snapshot_id=pin.snapshot_id, **options).to_arrow().to_pylist()

    def _runs(self, job):
        try:
            table = self.catalog.load_table(("meta", "pipeline_runs"))
        except NoSuchTableError:
            return []
        return sorted(
            table.scan(row_filter=And(EqualTo("job_name", job), In("status", _SUCCESS)))
            .to_arrow().to_pylist(),
            key=lambda row: (row["published_at"] or row["started_at"], row["pipeline_run_id"]),
            reverse=True,
        )

    @staticmethod
    def _receipt(run):
        metrics = json.loads(run.get("metrics_json") or "{}")
        return metrics.get("output_snapshots", {}), metrics.get("build_metadata", {})

    def _pinned_build(self, job, names, selectors, *, optional=False, as_of=None, run_id=None):
        """Resolve one coherent audited publish; historical selection never reads current snapshots."""
        for run in self._runs(job):
            if run_id is not None and run["pipeline_run_id"] != run_id:
                continue
            if as_of is not None and (run["published_at"] or run["started_at"]) > as_of:
                continue
            outputs, metadata = self._receipt(run)
            if any(name not in outputs for name in names):
                continue
            if any(metadata.get(k) is not None and metadata[k] != v for k, v in selectors.items()):
                continue
            pins = {name: PinnedSnapshot(name, int(outputs[name])) for name in names}
            try:
                if any(
                    self.catalog.load_table(_table_id(name)).snapshot_by_id(pin.snapshot_id) is None
                    for name, pin in pins.items()
                ):
                    continue
            except NoSuchTableError:
                continue
            missing = {k: v for k, v in selectors.items() if k not in metadata}
            if missing:
                predicate = None
                for key, value in missing.items():
                    check = EqualTo(key, value)
                    predicate = check if predicate is None else And(predicate, check)
                if not self.rows(next(iter(pins.values())), predicate, fields=tuple(missing)):
                    continue
            return pins, metadata
        if optional:
            return {}, {}
        raise ValueError(f"no compatible audited publish for {job}")

    def _identity(self, pin, name, explicit, metadata, road_version=None):
        if explicit is not None:
            return explicit
        if metadata.get(name):
            return str(metadata[name])
        predicate = None if road_version is None else EqualTo("road_version", road_version)
        values = {row[name] for row in self.rows(pin, predicate, fields=(name,))}
        if len(values) != 1:
            raise ValueError(f"supply {name} explicitly for this pinned input")
        return values.pop()

    def _latest_assessment(self, as_of, target):
        """Use the same closed-hour CURRENT assessment after a road-only update."""
        cutoff = target.astimezone(UTC).replace(minute=0, second=0, microsecond=0)
        for run in self._runs("gold_basin_flood_assessment"):
            if (run["published_at"] or run["started_at"]) > as_of:
                continue
            outputs, metadata = self._receipt(run)
            set_id = metadata.get("assessment_set_id")
            if set_id and ASSESSMENT in outputs:
                pin = PinnedSnapshot(ASSESSMENT, int(outputs[ASSESSMENT]))
                if self.catalog.load_table(_table_id(ASSESSMENT)).snapshot_by_id(pin.snapshot_id) is None:
                    continue
                matches = self.rows(pin, And(
                    EqualTo("assessment_set_id", set_id), EqualTo("target_time", cutoff),
                    EqualTo("window_hours", 3), EqualTo("assessment_type", "CURRENT"),
                ), fields=("assessment_set_id",))
                if matches:
                    return set_id, cutoff
        return None

    def plan(self, request):
        if request.mode == "live" and not request.assessment_set_id:
            weather = self._latest_assessment(request.as_of, request.target or request.as_of)
            if weather:
                request = request.model_copy(update={
                    "assessment_set_id": weather[0], "assessment_target": weather[1],
                })
        historic_cutoff = request.as_of if request.mode == "operational_replay" else None
        pins, road_metadata = self._pinned_build(
            "silver_road_network", (ROAD, BASIN),
            {"road_version": request.road_version} if request.road_version else {},
            as_of=historic_cutoff,
        )
        road = self._identity(pins[ROAD], "road_version", request.road_version, road_metadata)
        profile_filters = {"road_version": road}
        if request.routing_profile_version:
            profile_filters["routing_profile_version"] = request.routing_profile_version
        profile_pins, profile_metadata = self._pinned_build(
            "silver_road_routing_profile", (PROFILE,), profile_filters, as_of=historic_cutoff,
        )
        pins.update(profile_pins)
        profile = self._identity(pins[PROFILE], "routing_profile_version",
                                 request.routing_profile_version, profile_metadata, road)
        terrain_filter = {"road_version": road}
        if profile_metadata.get("terrain_version"):
            terrain_filter["terrain_version"] = profile_metadata["terrain_version"]
        if profile_metadata.get("terrain_snapshot_id"):
            snapshot_id = int(profile_metadata["terrain_snapshot_id"])
            require_snapshot(self.catalog.load_table(_table_id(TERRAIN)), snapshot_id, TERRAIN)
            pins[TERRAIN] = PinnedSnapshot(TERRAIN, snapshot_id)
        else:
            pins.update(self._pinned_build(
                "silver_road_edge_terrain", (TERRAIN,), terrain_filter, as_of=historic_cutoff,
            )[0])
        access_filters = {"road_version": road}
        if request.access_build_version:
            access_filters["access_build_version"] = request.access_build_version
        access_pins, access_metadata = self._pinned_build(
            "silver_road_access_points", (ACCESS,), access_filters, as_of=historic_cutoff,
        )
        pins.update(access_pins)
        access = self._identity(pins[ACCESS], "access_build_version",
                                request.access_build_version, access_metadata, road)
        if request.crossing_ids:
            pins.update(self._pinned_build(
                "silver_river_crossings", (CROSSING,), {"road_version": road}, as_of=historic_cutoff,
            )[0])
        # Pin the latest audited status table. Row available_at/valid_from control as-of use.
        status_filters = {"road_version": road}
        if request.status_match_version:
            status_filters["match_version"] = request.status_match_version
        status_pins, status_metadata = self._pinned_build(
            "road_status_ingest", (STATUS,), status_filters,
            optional=request.status_pipeline_run_id is None,
            as_of=(request.as_of if request.mode in {"live", "operational_replay"} else None),
            run_id=request.status_pipeline_run_id,
        )
        if request.status_snapshot_id and (
            STATUS not in status_pins or status_pins[STATUS].snapshot_id != request.status_snapshot_id
        ):
            raise ValueError("road status event does not refer to the audited snapshot")
        pins.update(status_pins)
        if request.assessment_set_id:
            # The assessment pipeline owns this dataset and publishes its snapshot to Meta.
            assessment_pins, _ = self._pinned_build(
                "gold_basin_flood_assessment", (ASSESSMENT,),
                {"assessment_set_id": request.assessment_set_id},
                as_of=request.as_of if request.mode != "retrospective" else None,
            )
            pins.update(assessment_pins)
        selection = {
            "request": request.model_dump(mode="json"),
            "road_version": road, "routing_profile_version": profile, "access_build_version": access,
            "status_match_version": status_metadata.get("match_version"),
            "pins": {name: pin.snapshot_id for name, pin in sorted(pins.items())},
            "algorithm_version": POLICY,
        }
        return {"scenario_id": f"road-scenario-{_digest(selection)[:24]}", **selection}

    @staticmethod
    def _check_plan(plan):
        unsigned = {k: v for k, v in plan.items() if k != "scenario_id"}
        if plan.get("algorithm_version") != POLICY or plan["scenario_id"] != f"road-scenario-{_digest(unsigned)[:24]}":
            raise ValueError("road scenario plan identity mismatch")

    def inputs(self, plan):
        self._check_plan(plan)
        pins = {name: PinnedSnapshot(name, snapshot) for name, snapshot in plan["pins"].items()}
        request = ScenarioRequest.model_validate(plan["request"])
        road = EqualTo("road_version", plan["road_version"])
        road_rows = self.rows(pins[ROAD], road)
        profile_rows = self.rows(pins[PROFILE], And(
            road, EqualTo("routing_profile_version", plan["routing_profile_version"]),
            EqualTo("vehicle_profile_id", request.vehicle_profile_id),
        ))
        if not road_rows or not profile_rows:
            raise ValueError("pinned road/vehicle profile has no data")
        access = self.rows(pins[ACCESS], And(road, EqualTo("access_build_version", plan["access_build_version"])))
        if not access:
            raise ValueError("pinned access point version has no data")
        return pins, request, tuple(make_roads(road_rows, profile_rows)), access

    def _publish(self, table_name, scenario_id, rows):
        if not rows:
            return None
        key = _table_id(table_name)
        table = self.store.ensure_table(key)
        table.refresh()
        payload = pa.Table.from_pylist(rows, schema=table_schema(key))
        previous = table.scan(row_filter=EqualTo("scenario_id", scenario_id)).to_arrow().to_pylist()
        if previous:
            key_columns = {
                SCENARIO: ("scenario_id",), DISRUPTION: ("road_edge_id", "direction"),
                REACHABILITY: ("access_point_id", "destination_group"),
            }[table_name]
            order = lambda r: tuple(r[k] for k in key_columns)
            if sorted(previous, key=order) != sorted(payload.to_pylist(), key=order):
                raise ValueError(f"immutable road scenario conflicting rows in {table_name}")
        else:
            table.append(payload)
            table.refresh()
        snapshot = table.current_snapshot()
        return PublishedSnapshot(table_name, snapshot.snapshot_id, len(rows), len(snapshot.manifests(table.io)))

    def execute(self, plan, *, orchestrator_run_id):
        pins, request, roads, access_rows = self.inputs(plan)
        scenario_id = plan["scenario_id"]
        for run in self._runs(JOB):
            if run["pipeline_run_id"] == scenario_id:
                return {"status": "skipped", "scenario_id": scenario_id}
        target = request.target or request.as_of
        if CROSSING in pins:
            cross = self.rows(
                pins[CROSSING], And(EqualTo("road_version", plan["road_version"]),
                                    In("crossing_id", request.crossing_ids)),
            )
            if {row["crossing_id"] for row in cross} != set(request.crossing_ids):
                raise ValueError("crossing reference absent in the pinned graph")
            if any(row["crossing_type"] not in {"bridge", "ford"} for row in cross):
                raise ValueError("select a confirmed type or explicitly simulate closing a road edge")
        else:
            cross = ()
        blocked_edges = set(request.close_edge_ids) | {row["road_edge_id"] for row in cross}
        if blocked_edges.difference(road.edge_id for road in roads):
            raise ValueError("hypothetical closure edge is outside the pinned graph")
        evidence = []
        if STATUS in pins:
            predicate = EqualTo("road_version", plan["road_version"])
            if plan.get("status_match_version"):
                predicate = And(predicate, EqualTo("match_version", plan["status_match_version"]))
            evidence = self.rows(pins[STATUS], predicate)
        risk = {}
        if ASSESSMENT in pins:
            assessments = self.rows(pins[ASSESSMENT], EqualTo("assessment_set_id", request.assessment_set_id))
            eligible = [
                row for row in assessments if row["target_time"] == (request.assessment_target or target)
                and row["window_hours"] == 3
                and (request.mode == "retrospective" or row["published_at"] <= request.as_of)
            ]
            if not eligible:
                raise ValueError("assessment set has no available 3-hour assessment for the requested target")
            risk = basin_risks(eligible, self.rows(pins[BASIN], EqualTo("road_version", plan["road_version"])))
        scenario = build_conditions(
            evidence, as_of=request.as_of, target=target, vehicle=request.vehicle_profile_id,
            risks=risk, hypothetical={(edge, d) for edge in blocked_edges for d in ("forward", "reverse")},
            replay=request.mode == "retrospective",
        )
        all_arcs = {(road.edge_id, direction) for road in roads for direction in ("forward", "reverse")}
        if set(scenario).difference(all_arcs):
            raise ValueError("road condition does not match the pinned road graph")
        closed, penalties = route_policy(scenario, risk_factor=request.risk_factor,
                                          unknown_weight=request.unknown_risk_weight)
        points = [point_ref(row) for row in access_rows]
        origins = []
        gateways = []
        groups = {group: [] for group in _GROUPS}
        for point, row in zip(points, access_rows, strict=True):
            if row["point_type"] == "settlement":
                origins.append(point)
            elif point.edge_id is not None and row["point_type"] == "external_gateway":
                gateways.append(point)
            elif row["point_type"] == "facility":
                group = row.get("destination_group") or row.get("facility_type")
                if group == "healthcare" or (group == "shelter" and (
                    request.allow_tagged_shelters or row["is_verified_evacuation_site"]
                )):
                    groups[group].append(point)
                if row["is_verified_evacuation_site"]:
                    groups["evacuation_verified"].append(point)

        travel_multipliers = {key: item.travel_multiplier for key, item in scenario.items()}
        outcomes = evaluate_accessibility(
            Network(roads, points), origins, groups, gateways, closed, travel_multipliers,
        )
        for row in load_dataset_registry(self.settings.project_root / "config/shared/metadata.yaml",
                                         catalog_name=self.catalog.name):
            if row["dataset_id"].split(".", 1)[1] in {SCENARIO, DISRUPTION, REACHABILITY}:
                self.meta.register_dataset(row)
        required_outputs = (SCENARIO,)
        if scenario:
            required_outputs += (DISRUPTION,)
        if outcomes:
            required_outputs += (REACHABILITY,)
        audit = SparkAuditRequest(
            pipeline_run_id=scenario_id, orchestrator_run_id=orchestrator_run_id, job_name=JOB,
            build_signature=_digest(plan), config_hash=_digest(plan["request"]), policy_id=POLICY,
            algorithm_version=POLICY, input_snapshots=tuple(pins.values()), required_outputs=required_outputs,
            started_at=datetime.now(UTC), build_metadata={"scenario_id": scenario_id, "road_version": plan["road_version"]},
        )
        self.audit.start(audit)
        try:
            affected = [{
                "scenario_id": scenario_id, "road_edge_id": edge, "road_version": plan["road_version"],
                "routing_profile_version": plan["routing_profile_version"], "valid_time": target,
                "direction": direction, "assessment_set_id": request.assessment_set_id,
                "risk_penalty": item.risk_penalty,
                "passable": False if item.state.startswith("closed_") else (
                    True if item.state == "open_confirmed" else None
                ),
                "passability_state": item.state, "evidence_id": item.evidence_id,
                "travel_time_multiplier": item.travel_multiplier, "risk_cost_multiplier": penalties[(edge, direction)],
                "quality_status": "warning" if item.state in {"unknown", "closed_hypothetical"} else "passed",
            } for (edge, direction), item in scenario.items()]
            common = {"scenario_id": scenario_id, "road_version": plan["road_version"],
                      "access_build_version": plan["access_build_version"], "valid_time": target}
            accessibility = [
                {**common, **row, "quality_status": "warning" if row["access_status"] == "unknown" else "passed"}
                for row in outcomes
            ]
            road_output = self._publish(DISRUPTION, scenario_id, affected)
            access_output = self._publish(REACHABILITY, scenario_id, accessibility)
            registration = self._publish(SCENARIO, scenario_id, [{
                **common, "routing_profile_version": plan["routing_profile_version"],
                "vehicle_profile_id": request.vehicle_profile_id, "assessment_set_id": request.assessment_set_id,
                "scenario_mode": request.mode, "as_of_time": request.as_of, "unknown_risk_weight": request.unknown_risk_weight,
                "risk_factor": request.risk_factor, "input_document_json": json.dumps(plan, sort_keys=True),
            }])
            now = datetime.now(UTC)
            count_unknown = sum(row["access_status"] == "unknown" for row in outcomes)
            self.audit.finalize_success(
                audit, tuple(x for x in (registration, road_output, access_output) if x),
                quality_rows=({
                    "pipeline_run_id": scenario_id, "check_phase": "pre_publish", "dataset_id": REACHABILITY,
                    "rule_id": "road_accessibility_unknown", "rule_version": "v1", "scope_key": scenario_id,
                    "severity": "warning", "status": "failed" if count_unknown or not outcomes else "passed",
                    "observed_value_json": json.dumps({"unknown": count_unknown, "evaluated": len(outcomes)}),
                    "expected_value_json": None, "failed_row_count": count_unknown, "sample_uri": None,
                    "snapshot_table": REACHABILITY if access_output else None,
                    "snapshot_id": access_output.snapshot_id if access_output else None, "checked_at": now,
                },),
            )
        except Exception as error:
            self.audit.finalize_failure(audit, f"road_scenario_{type(error).__name__.lower()}")
            raise
        return {
            "status": "succeeded" if not count_unknown and outcomes else "succeeded_with_warning",
            "scenario_id": scenario_id, "settlement_destination_pairs": len(outcomes),
            "isolated_in_scenario": sum(row["access_status"] == "isolated_in_scenario" for row in outcomes),
            "snapshots": {part.table: part.snapshot_id for part in (registration, road_output, access_output) if part},
        }

    def audited_scenario(self, scenario_id):
        for run in self._runs(JOB):
            if run["pipeline_run_id"] == scenario_id:
                outputs, _ = self._receipt(run)
                row, = self.rows(PinnedSnapshot(SCENARIO, int(outputs[SCENARIO])),
                                 EqualTo("scenario_id", scenario_id))
                return json.loads(row["input_document_json"]), outputs
        raise ValueError("requested road scenario is not published")


def build_road_scenario_runtime():
    return RoadScenarioRuntime(LakehouseSettings())
