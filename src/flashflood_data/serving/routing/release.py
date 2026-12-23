"""Reconstruct directed road states for one target in an immutable risk release."""

import json
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from functools import lru_cache
from threading import Lock

from pydantic import Field
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.expressions import And, EqualTo, In
from shapely import from_wkb

from flashflood_data.pipelines.gold_impact.assessment import (
    ASSESSMENT,
    DECISION_FIELDS,
    current_assessment,
)
from flashflood_data.pipelines.gold_impact.coverage import verified_coverage
from flashflood_data.pipelines.gold_impact.inputs import BASINS
from flashflood_data.pipelines.gold_impact.models import ROAD_IMPACT
from flashflood_data.pipelines.gold_impact.road_policy import road_travel_multiplier
from flashflood_data.pipelines.gold_road_accessibility.runtime import (
    ACCESS,
    PROFILE,
    ROAD,
    STATUS,
    TERRAIN,
    make_roads,
    point_ref,
)
from flashflood_data.pipelines.silver_road_access_points.reader import pinned_rows
from flashflood_data.serving.routing.exposure import basin_exposure, route_exposure
from flashflood_data.serving.routing.graph import (
    AccessPoint,
    Network,
    project_geometry,
    snapped_coordinates,
)
from flashflood_data.serving.routing.pins import PinIndex
from flashflood_data.serving.routing.terrain import (
    RoadTerrain,
    elevation_samples,
    less_steep_route,
    summarize_surface,
)
from flashflood_data.serving.simulation_scope import identity, matches
from flashflood_data.shared.gold_impact_tables import RELEASE
from flashflood_data.shared.release_routing import MapPoint, ReleaseRoadContext, ReleaseRouteRequest
from flashflood_data.shared.routing_policy import (
    EXPERIMENTAL_BASIN_EXCLUSION,
    STRICT_BASIN_EXCLUSION,
)
from flashflood_data.shared.spark.models import PinnedSnapshot
from flashflood_data.storage.object_store import ObjectPublisher

_ROAD_FIELDS = ("road_edge_id", "from_node_id", "to_node_id", "length_m", "oneway")
_PROFILE_FIELDS = (
    "road_edge_id", "direction", "access_status", "base_travel_time_s", "adjusted_travel_time_s",
)
_ROUTE_SELECTION_POLICY = "minimize_basin_warning_distance_v1"


def _unnamed_label(row, coords):
    kinds = {
        "healthcare": "Cơ sở y tế", "education": "Trường học", "power_infrastructure": "Hạ tầng điện",
        "shelter": "Điểm trú", "emergency_response": "Ứng cứu", "civic_support": "Công trình công cộng",
    }
    kind = "Khu dân cư" if row["point_type"] == "settlement" else kinds.get(row.get("facility_type"), "Công trình")
    position = f" · {coords[1]:.5f}, {coords[0]:.5f}" if coords else ""
    return f"{kind} chưa có tên{position}"


class ReleaseRoadRequest(ReleaseRoadContext):
    limit: int = Field(default=1000, ge=1, le=5000)
    offset: int = Field(default=0, ge=0)


def _snapshot(refs, table, *, optional=False):
    ids = [ref["iceberg_snapshot_id"] for ref in json.loads(refs) if ref["table_name"] == table]
    if not ids and optional:
        return None
    if len(ids) != 1 or type(ids[0]) is not int or ids[0] <= 0:
        raise ValueError(f"Release lacks a unique snapshot for {table}")
    return ids[0]


@dataclass(frozen=True)
class RoadStates:
    graph_keys: tuple
    covered: set
    exceptions: dict

    @classmethod
    def reconstruct(cls, graph_keys, covered, exception_rows, counts):
        graph = set(graph_keys)
        if not covered <= graph:
            raise ValueError("Release coverage contains a road direction outside its pinned graph")
        exceptions = {}
        for row in exception_rows:
            key = row["road_edge_id"], row["direction"]
            if key not in graph or key in exceptions:
                raise ValueError("Release contains an unexpected or duplicate road exception")
            if ("UNKNOWN" in row["hazard_flags"]) == (key in covered):
                raise ValueError("Release coverage and the road exception disagree")
            exceptions[key] = row
        actual = {
            "graph_arc_count": len(graph),
            "covered_arc_count": len(covered),
            "unknown_arc_count": len(graph) - len(covered),
            "exception_row_count": len(exceptions),
        }
        if any(counts[name] != value for name, value in actual.items()):
            raise ValueError("Road state counts differ from the published release")
        return cls(tuple(sorted(graph)), covered, exceptions)

    @classmethod
    def from_impact(cls, impact):
        """Validate the same direction and coverage invariants before publication."""
        def keys(rows):
            return {(edge, side) for _, edge, side, _ in rows}

        def exceptions():
            for row in impact.rows:
                yield {**row, "evidence_refs": json.dumps(row["evidence_refs"]) if row["field_status"] else None}

        return cls.reconstruct(keys(impact.graph_keys), keys(impact.covered_keys), exceptions(), impact.summary)

    def routing_status(self, key, warnings):
        detail = self.exceptions.get(key, {})
        if detail.get("field_status") == "CONFIRMED_CLOSED":
            return "EXCLUDED_CONFIRMED_CLOSURE"
        if key in warnings:
            return "BASIN_WARNING"
        if "AVOID_BY_POLICY" in detail.get("hazard_flags", ()):
            return "EXCLUDED_RISK"
        if key not in self.covered:
            return "EXCLUDED_UNKNOWN"
        return "ELIGIBLE"

    def page(self, offset, limit, warnings=()):
        for edge, direction in self.graph_keys[offset:offset + limit]:
            key = edge, direction
            detail = self.exceptions.get(key, {})
            verified = key in self.covered
            flags = detail.get("hazard_flags", [])
            field_status = detail.get("field_status")
            status = self.routing_status(key, warnings)
            yield {
                "road_edge_id": edge, "direction": direction, "field_status": field_status,
                "routing_status": status, "is_routing_excluded": status.startswith("EXCLUDED_"),
                "coverage_verified": verified, "hazard_flags": flags,
                "reason_codes": detail.get("reason_codes", [] if verified else ["COVERAGE_MISSING"]),
                "contributing_basin_ids": detail.get("contributing_basin_ids", []),
                "closure_evidence_ids": detail.get("closure_evidence_ids", []),
            }


def _baseline_exclusions(baseline, states, warnings, target, future_states):
    """Explain exclusions on the traversed reference route in travel order."""
    if baseline is None:
        return []
    frames = [(target, states, warnings)] + [
        (target + timedelta(hours=lead), future, {})
        for lead, future in enumerate(future_states, start=1)
    ]
    exclusions = []
    for edge_id, direction in dict.fromkeys(
        (ref["edge_id"], ref["direction"]) for ref in baseline["ordered_edge_refs"]
    ):
        key = edge_id, direction
        reasons = []
        for time, frame, frame_warnings in frames:
            status = frame.routing_status(key, frame_warnings)
            if status != "BASIN_WARNING" and not status.startswith("EXCLUDED_"):
                continue
            basins = frame_warnings.get(key) if status == "BASIN_WARNING" else None
            detail = frame.exceptions.get(key, {})
            reasons.append({
                "target_time": time.isoformat(),
                "code": status,
                "basin_ids": sorted(basins or detail.get("contributing_basin_ids", [])),
            })
        if reasons:
            exclusions.append({"road_edge_id": edge_id, "direction": direction, "reasons": reasons})
    return exclusions


class ReleaseRoadService:
    def __init__(self, catalog, store, read_exceptions, coverage_bucket="warehouse"):
        self.catalog = catalog
        self.coverage = ObjectPublisher(store, coverage_bucket)
        self.read_exceptions = read_exceptions
        self._load = lru_cache(maxsize=1)(self._load_state)
        self._network_key = self._network_data = None
        self._live_preview_roads = None
        self._point_catalog = lru_cache(maxsize=1)(self._load_point_catalog)
        self._warning_basins = lru_cache(maxsize=1)(self._load_warning_basins)
        self._load_lock = Lock()

    def _check_scope(self, manifest, simulation_id):
        if not matches(manifest["run_mode"], manifest.get("simulation_id"), simulation_id):
            raise ValueError("Release scope mismatch")
        # Cleanup can withdraw a simulated manifest while the road graph stays cached.
        if simulation_id and self._manifest(manifest["release_id"]).get("simulation_id") != simulation_id:
            raise ValueError("Simulation is unavailable")

    def _manifest(self, release_id):
        try:
            table = self.catalog.load_table(RELEASE)
        except NoSuchTableError as exc:
            raise ValueError("No published risk release matches the request") from exc
        rows = table.scan(row_filter=EqualTo("release_id", release_id)).to_arrow().to_pylist()
        if len(rows) != 1 or rows[0]["status"] != "PUBLISHED":
            raise ValueError("No unique published risk release matches the request")
        return rows[0]

    def _read(self, pin, expression=None, fields=None):
        return pinned_rows(
            self.catalog, pin, row_filter=expression, selected_fields=fields,
        ).to_arrow().to_pylist()

    def _roads_and_profiles(self, manifest, vehicle, *, routing=False, edge_ids=None):
        refs = manifest["input_snapshot_refs"]
        version = EqualTo("road_version", manifest["road_version"])
        if edge_ids is not None:
            version = And(version, In("road_edge_id", edge_ids))
        roads = self._read(
            PinnedSnapshot(ROAD, _snapshot(refs, ROAD)), version,
            (*_ROAD_FIELDS, "geometry_wkb", "highway_class", "bridge", "tunnel", "osm_layer", "surface")
            if routing else _ROAD_FIELDS,
        )
        profiles = self._read(
            PinnedSnapshot(PROFILE, _snapshot(refs, PROFILE)), And(
                version, EqualTo("routing_profile_version", manifest["routing_profile_version"]),
                EqualTo("vehicle_profile_id", vehicle),
            ), (*_PROFILE_FIELDS, "terrain_version") if routing else _PROFILE_FIELDS,
        )
        if not roads or not profiles or len({row["road_edge_id"] for row in roads}) != len(roads):
            raise ValueError("Invalid road or vehicle graph in the release snapshots")
        return roads, profiles

    def _graph_keys(self, manifest, vehicle):
        roads, profiles = self._roads_and_profiles(manifest, vehicle)
        for road in make_roads(roads, profiles):
            if road.forward_allowed:
                yield road.edge_id, "forward"
            if road.reverse_allowed:
                yield road.edge_id, "reverse"

    @staticmethod
    def _target_coverage(manifest, target, vehicle):
        targets = {value.astimezone(UTC).isoformat() for value in manifest["target_times"]}
        target_stamp = target.isoformat()
        if target_stamp not in targets:
            raise ValueError("Target time does not belong to the published risk release")
        summary = json.loads(manifest["coverage_summary"])
        counts = [item for item in summary["by_target_profile"]
                  if item["target_time"] == target_stamp and item["vehicle_profile_id"] == vehicle]
        if len(counts) != 1:
            raise ValueError("Vehicle profile does not belong to this release target")
        return summary, targets, counts[0]

    def _load_state(self, release_id, target, vehicle):
        manifest = self._manifest(release_id)
        summary, targets, counts = self._target_coverage(manifest, target, vehicle)
        target_stamp = target.isoformat()
        try:
            coverage = verified_coverage(
                self.coverage, release_id, manifest["road_version"], targets,
                {**manifest, "coverage_summary": summary},
            )
            covered = {(edge, side) for stamp, edge, side, profile in coverage
                       if stamp == target_stamp and profile == vehicle}
            del coverage
            graph_keys = self._graph_keys(manifest, vehicle)
            road_pin = _snapshot(manifest["output_snapshot_refs"], ROAD_IMPACT)
            exceptions = self.read_exceptions(
                road_pin, release_id, manifest["road_version"], target, vehicle,
            )
            states = RoadStates.reconstruct(graph_keys, covered, exceptions, counts)
        except (ValueError, KeyError, OSError) as exc:
            raise RuntimeError("Release road graph, exceptions or coverage are unverifiable") from exc
        return manifest, states

    def states(self, params, *, simulation_id=None):
        query = ReleaseRoadRequest.model_validate(params)
        target = query.target_time.astimezone(UTC)
        with self._load_lock:
            manifest, states = self._load(query.release_id, target, query.vehicle_profile_id)
            self._check_scope(manifest, simulation_id)
            warnings, _ = self._route_warnings(manifest, states, target)
        total = len(states.graph_keys)
        next_offset = query.offset + query.limit
        return {
            "release_id": query.release_id, "target_time": target.isoformat(),
            "vehicle_profile_id": query.vehicle_profile_id, "road_version": manifest["road_version"],
            "graph_version": manifest["graph_version"], "routing_policy_id": manifest["routing_policy_id"],
            "route_selection_policy": _ROUTE_SELECTION_POLICY,
            **identity(simulation_id), "run_mode": manifest["run_mode"], "freshness_deadline": manifest["freshness_deadline"].isoformat(),
            "is_stale": manifest["run_mode"] == "operational"
            and datetime.now(UTC) >= manifest["freshness_deadline"],
            "total": total, "offset": query.offset, "next_offset": next_offset if next_offset < total else None,
            "rows": list(states.page(query.offset, query.limit, warnings)),
        }

    def _route_data(self, release_id, vehicle):
        return self.network_for(self._manifest(release_id), vehicle)

    def network_for(self, manifest, vehicle):
        """Share only static network data, under _load_lock, across compatible hours."""
        refs = manifest["input_snapshot_refs"]
        key = (
            vehicle, manifest["road_version"], manifest["routing_profile_version"],
            manifest["access_build_version"], manifest["routing_policy_id"],
            manifest.get("routing_aoi_version"),
            *(_snapshot(refs, name, optional=name == TERRAIN) for name in (ROAD, PROFILE, ACCESS, TERRAIN)),
        )
        if self._network_key != key:
            self._network_key = self._network_data = None
            self._network_data = self._prepare_network(manifest, vehicle)
            self._network_key = key
        return self._network_data

    def _prepare_network(self, manifest, vehicle):
        refs = manifest["input_snapshot_refs"]
        road_version = manifest["road_version"]
        roads, profiles = self._roads_and_profiles(manifest, vehicle, routing=True)
        access = self._access_points(_snapshot(refs, ACCESS), road_version, manifest["access_build_version"])
        points = {row["access_point_id"]: point_ref(row) for row in access}
        network = Network(make_roads(roads, profiles), points.values())
        network.pin_index = PinIndex.for_release(network, roads, manifest.get("routing_aoi_version"))
        terrain_snapshot = _snapshot(refs, TERRAIN, optional=True)
        versions = {row["terrain_version"] for row in profiles}
        terrain_version = versions.pop() if len(versions) == 1 else None
        terrain = RoadTerrain(
            self._read, PinnedSnapshot(TERRAIN, terrain_snapshot) if terrain_snapshot else None,
            road_version, terrain_version,
        )
        return network, points, terrain, terrain_version if terrain_snapshot else None

    def _access_points(self, snapshot, road_version, access_version):
        rows = self._read(PinnedSnapshot(ACCESS, snapshot), And(
            EqualTo("road_version", road_version), EqualTo("access_build_version", access_version),
        ), fields=(
            "access_point_id", "road_edge_id", "edge_fraction", "point_type", "snap_status",
            "name", "facility_type", "source_feature_id", "position_method", "is_verified_evacuation_site",
            "geometry_wkb", "crs",
        ))
        if not rows or len({row["access_point_id"] for row in rows}) != len(rows):
            raise ValueError("Invalid access points in the release snapshots")
        return rows

    def _load_point_catalog(self, road_pin, access_pin, road_version, access_version, policy):
        access = [
            row for row in self._access_points(access_pin, road_version, access_version)
            if (row["point_type"] == "settlement" or (
                row["point_type"] == "facility" and (
                    row["is_verified_evacuation_site"] or policy == EXPERIMENTAL_BASIN_EXCLUSION
                )
            ))
        ]
        if not access:
            return []
        edges = sorted({row["road_edge_id"] for row in access if row["road_edge_id"] and row["snap_status"] == "snapped"})
        roads = self._read(PinnedSnapshot(ROAD, road_pin), And(
            EqualTo("road_version", road_version), In("road_edge_id", edges),
        ), fields=("road_edge_id", "geometry_wkb")) if edges else []
        geometries = {row["road_edge_id"]: row["geometry_wkb"] for row in roads}
        if len(geometries) != len(roads):
            raise ValueError("Duplicate road edges in the release snapshots")
        points = []
        for row in access:
            name = (row["name"] or "").strip()
            automatic_snap = row["snap_status"] == "too_far"
            if row["snap_status"] == "snapped":
                coords = snapped_coordinates(geometries.get(row["road_edge_id"]), row["edge_fraction"])
            elif (
                automatic_snap and name and row.get("geometry_wkb") and row.get("crs") == "EPSG:4326"
                and (row["point_type"] == "settlement" or policy == EXPERIMENTAL_BASIN_EXCLUSION)
            ):
                point = from_wkb(row["geometry_wkb"], on_invalid="ignore")
                coords = (point.x, point.y) if point is not None and point.geom_type == "Point" and not point.is_empty else None
            else:
                continue
            if coords is None:
                continue
            points.append({
                "access_point_id": row["access_point_id"], "name": name or _unnamed_label(row, coords),
                "facility_type": row.get("facility_type"),
                "catalog_id": row.get("source_feature_id") if row.get("position_method") == "catalog_candidate" else None,
                **({"from_settlement_catalog": True} if row.get("position_method") == "settlement_catalog" else {}),
                "has_source_name": bool(name), "point_type": row["point_type"], "coordinates": coords,
                "is_verified_evacuation_site": row["is_verified_evacuation_site"] and not automatic_snap,
                **({"automatic_snap": True} if automatic_snap else {}),
            })
        return sorted(points, key=lambda row: (not row["has_source_name"], row["name"], row["access_point_id"]))

    def selectable_points(self, manifest):
        refs = manifest["input_snapshot_refs"]
        selectable = self._point_catalog(
            _snapshot(refs, ROAD), _snapshot(refs, ACCESS), manifest["road_version"],
            manifest["access_build_version"], manifest["routing_policy_id"],
        )
        if manifest["routing_policy_id"] == EXPERIMENTAL_BASIN_EXCLUSION:
            return [{**point, "is_simulation_destination": True} for point in selectable]
        return selectable

    def points(self, params, *, simulation_id=None):
        query = ReleaseRoadContext.model_validate(params)
        with self._load_lock:
            manifest = self._manifest(query.release_id)
            self._check_scope(manifest, simulation_id)
            self._target_coverage(manifest, query.target_time.astimezone(UTC), query.vehicle_profile_id)
            return self.selectable_points(manifest)

    def _load_warning_basins(self, release_id, target):
        manifest = self._manifest(release_id)
        refs = manifest["input_snapshot_refs"]
        assessment_pin = _snapshot(refs, ASSESSMENT, optional=True)
        basin_pin = _snapshot(refs, BASINS, optional=True)
        policy = manifest["routing_policy_id"]
        if (
            assessment_pin is None or basin_pin is None
            or policy not in {EXPERIMENTAL_BASIN_EXCLUSION, STRICT_BASIN_EXCLUSION}
        ):
            return None

        simulation = None
        fields = DECISION_FIELDS
        if manifest["run_mode"] == "simulation":
            simulation = {"simulation_id": manifest["simulation_id"], "graph_version": manifest["graph_version"]}
            fields += ("run_mode", "simulation_id")
        decisions = self._read(PinnedSnapshot(ASSESSMENT, assessment_pin), And(
            In("assessment_set_id", manifest["assessment_set_ids"]), EqualTo("target_time", target),
            EqualTo("basin_version", manifest["basin_version"]), EqualTo("assessment_type", "CURRENT"),
            EqualTo("window_hours", 3),
        ), fields)
        flagged = {}
        for row in decisions:
            result = current_assessment(row, simulation=simulation, allow_experimental_routing=policy == EXPERIMENTAL_BASIN_EXCLUSION)
            if result["routing_ready"] and result["priority_level"] in {"MONITOR", "PRIORITY_REVIEW"}:
                flagged[result["basin_id"]] = result["priority_level"]
        if not decisions or len({row["basin_id"] for row in decisions}) != len(decisions):
            return None
        shapes = self.warning_geometries(manifest, flagged)
        return shapes if shapes.keys() == flagged.keys() else None

    def warning_geometries(self, manifest, flagged):
        if not flagged:
            return {}
        basin_pin = _snapshot(manifest["input_snapshot_refs"], BASINS)
        rows = self._read(PinnedSnapshot(BASINS, basin_pin), And(
            EqualTo("basin_version", manifest["basin_version"]), In("basin_id", flagged),
        ), ("basin_id", "geometry_wkb", "crs"))
        basins = {}
        for row in rows:
            shape = from_wkb(row["geometry_wkb"], on_invalid="ignore")
            if (
                row["crs"] not in {"EPSG:4326", "OGC:CRS84"}
                or shape is None or shape.is_empty or not shape.is_valid
                or shape.geom_type not in {"Polygon", "MultiPolygon"}
                or row["basin_id"] in basins
            ):
                return {}
            basins[row["basin_id"]] = flagged[row["basin_id"]], project_geometry(shape)
        return basins if basins.keys() == flagged.keys() else {}

    def _route_warnings(self, manifest, states, target, *, geometries=None):
        candidates = {
            key: detail["contributing_basin_ids"]
            for key, detail in states.exceptions.items()
            if key in states.covered and detail.get("field_status") != "CONFIRMED_CLOSED"
            and "AVOID_BY_POLICY" in detail["hazard_flags"]
            and "BASIN_AVOID_POLICY" in detail["reason_codes"]
            and "VERIFIED_FOOTPRINT" not in detail["reason_codes"]
        }
        basins = geometries
        if basins is None:
            refs = manifest.get("input_snapshot_refs")
            if refs and _snapshot(refs, ASSESSMENT, optional=True) and _snapshot(refs, BASINS, optional=True):
                basins = self._warning_basins(manifest["release_id"], target)
        warnings = {
            key: tuple(sorted(affected))
            for key, basin_ids in candidates.items()
            if basins is not None and (affected := basins.keys() & set(basin_ids))
        }
        return warnings, basins

    @staticmethod
    def _travel_multipliers(manifest, states, closed):
        pin = _snapshot(manifest["input_snapshot_refs"], STATUS, optional=True)
        factors = {}
        for key, impact in states.exceptions.items():
            if key in closed or not impact.get("field_status") or not impact.get("evidence_refs"):
                continue
            refs = json.loads(impact["evidence_refs"])
            if isinstance(refs, dict):
                refs = refs["refs"]
            reports = [ref for ref in refs if ref["role"] == "ROAD_FIELD_STATUS"]
            if not reports:
                continue
            if len(reports) != 1:
                raise ValueError("Release contains multiple matched reports for one road direction")
            report = reports[0]
            if "travel_time_multiplier" not in report:
                continue
            match_version = report.get("match_version")
            if (
                pin is None or report["table_name"] != STATUS or report["iceberg_snapshot_id"] != pin
                or not isinstance(match_version, str) or not match_version.strip()
            ):
                raise ValueError("Road report is outside the release evidence snapshot")
            factor = road_travel_multiplier(report["travel_time_multiplier"])
            if factor != 1:
                factors[key] = factor
        return factors

    def compare(self, body, *, simulation_id=None):
        query = ReleaseRouteRequest.model_validate(body)
        vehicle = query.vehicle_profile_id
        target = query.target_time.astimezone(UTC)
        lookahead_missing = []
        future_states = []
        with self._load_lock:
            manifest, states = self._load(query.release_id, target, vehicle)
            self._check_scope(manifest, simulation_id)
            network, points, terrain, terrain_version = self._route_data(query.release_id, vehicle)
            warnings, basins = self._route_warnings(manifest, states, target)
            if query.lookahead_hours:
                targets = {stamp.astimezone(UTC) for stamp in manifest["target_times"]}
                requested = [target + timedelta(hours=lead) for lead in range(1, query.lookahead_hours + 1)]
                lookahead_missing = [stamp.isoformat() for stamp in requested if stamp not in targets]
                if not lookahead_missing:
                    future_states = [self._load(query.release_id, stamp, vehicle)[1] for stamp in requested]
        return self.compare_network(
            query, manifest, states, (network, points, terrain, terrain_version), warnings, basins,
            simulation_id=simulation_id, lookahead_missing=lookahead_missing, future_states=future_states,
        )

    def compare_network(self, query, manifest, states, route_data, warnings, basins, *,
                        simulation_id=None, lookahead_missing=(), future_states=()):
        network, points, terrain, terrain_version = route_data
        vehicle = query.vehicle_profile_id
        target = query.target_time.astimezone(UTC)
        submitted = query.model_dump(mode="json")
        pins, resolved = {}, []
        for side in ("origin", "destination"):
            endpoint = getattr(query, side)
            if isinstance(endpoint, MapPoint):
                hit = network.pin_index.snap(endpoint)
                if hit.snap_status != "snapped":
                    return {
                        **submitted, "status": "PIN_UNAVAILABLE", "side": side,
                        "reason": hit.snap_status, "max_distance_m": network.pin_index.max_distance_m,
                    }
                point = AccessPoint(side, hit.road_edge_id, hit.edge_fraction)
                pins[side] = {
                    "coordinates": network.coordinates(point),
                    "original_coordinates": (endpoint.longitude, endpoint.latitude),
                    "distance_m": hit.snap_distance_m, "connection_kind": "STRAIGHT_LINE",
                }
            else:
                point = points.get(endpoint)
            if point is None or network.node(point) is None:
                raise ValueError("select two road access points in the release")
            resolved.append(point)
        start, end = resolved
        if network.node(start) == network.node(end):
            raise ValueError("select two distinct road access points in the release")
        network = network.with_stops(p for side, p in zip(("origin", "destination"), resolved, strict=True) if side in pins)
        closed = {key for key in states.graph_keys if states.routing_status(key, warnings).startswith("EXCLUDED_")}
        if query.policy_mode == "strict":
            closed.update(warnings)
        for future in future_states:
            # No warning downgrade in the lookahead: coverage is required in every published frame.
            closed.update(key for key in future.graph_keys if future.routing_status(key, {}).startswith("EXCLUDED_"))
        confirmed_closed = {
            key for key, detail in states.exceptions.items() if detail.get("field_status") == "CONFIRMED_CLOSED"
        }
        baseline = network.route(
            start, end, metric="distance", closed=confirmed_closed,
            travel_multipliers=self._travel_multipliers(manifest, states, confirmed_closed),
        )
        arc_exposure = basin_exposure(warnings, basins) if warnings else None
        factors = self._travel_multipliers(manifest, states, closed)
        options = {"closed": closed, "penalties": factors, "travel_multipliers": factors, "arc_exposure": arc_exposure}
        main = None if lookahead_missing else network.route(start, end, metric="time", **options)
        if not lookahead_missing and (main is None or main.get("warning_distance_m", 0) > 0):
            shortest_exposure = network.route(
                start, end, metric="distance", closed=closed, travel_multipliers=factors, arc_exposure=arc_exposure,
            )
            if main is None or (
                shortest_exposure
                and (shortest_exposure["priority_review_distance_m"], shortest_exposure["warning_distance_m"])
                < (main["priority_review_distance_m"], main["warning_distance_m"])
            ):
                main = shortest_exposure
        alternative, reason = less_steep_route(network, start, end, main, terrain, **options)
        detour = None
        if alternative is None and main and main["length_m"] > 0:
            main_arcs = {(ref["edge_id"], ref["direction"]) for ref in main["ordered_edge_refs"]}
            timed = main["cost_unit"] == "s"
            detour_options = {
                "metric": "time" if timed else "distance",
                "penalties": factors if timed else None, "travel_multipliers": factors, "arc_exposure": arc_exposure,
            }
            overlap_cost_per_m = 3 * main["cost"] / main["length_m"]
            candidate = network.route(
                start, end, closed=closed, **detour_options,
                arc_cost=lambda arc, price: price + (overlap_cost_per_m * arc.distance if arc.key in main_arcs else 0),
            )
            if candidate and candidate["ordered_edge_refs"] != main["ordered_edge_refs"]:
                detour = candidate
            else:
                longest = max(main["ordered_edge_refs"], key=lambda ref: ref["length_m"])
                excluded = (longest["edge_id"], longest["direction"])
                detour = network.route(start, end, closed=closed | {excluded}, **detour_options)
            if detour:
                detour["non_main_distance_m"] = sum(
                    ref["length_m"] for ref in detour["ordered_edge_refs"]
                    if (ref["edge_id"], ref["direction"]) not in main_arcs
                )
        samples = terrain.samples((baseline, main, alternative, detour))
        measure_exposure = route_exposure(network.roads, basins, states.covered)
        routing_basis = "experimental" if pins or manifest["routing_policy_id"] == EXPERIMENTAL_BASIN_EXCLUSION else "validated"
        for route in (baseline, main, alternative, detour):
            if route is None:
                continue
            route["comparison_context"] = "baseline" if route is baseline else "release"
            route["routing_basis"] = routing_basis
            route.update(measure_exposure(route["ordered_edge_refs"]))
            route["reported_segments"] = [
                {**ref, "state": detail["field_status"], "hazard_flags": detail["hazard_flags"]}
                for ref in route["ordered_edge_refs"]
                if (detail := states.exceptions.get((ref["edge_id"], ref["direction"]), {})).get("field_status")
            ]
            related = {}
            for link in route["ordered_edge_refs"]:
                for basin in warnings.get((link["edge_id"], link["direction"]), ()):
                    edges = related.setdefault(basin, set())
                    if len(edges) < 12:
                        edges.add(link["edge_id"])
            route["basin_evidence"] = [
                {"basin_id": basin, "priority": basins[basin][0], "road_edge_ids": sorted(edges)}
                for basin, edges in sorted(related.items(), key=lambda item: (basins[item[0]][0] != "PRIORITY_REVIEW",
                                                                               item[0]))
            ]
            route["terrain"] = {**terrain.summarize(route), "profile_samples": elevation_samples(route, samples)}
            route["surface"] = summarize_surface(route, network.roads)
        excluded_baseline_segments = (
            _baseline_exclusions(baseline, states, warnings, target, future_states)
            if query.policy_mode == "strict" and main is None and not lookahead_missing else []
        )
        return {
            "status": "NO_RELIABLE_ROUTE" if lookahead_missing else ("OK" if main else "NO_VERIFIED_ROUTE"),
            "release_id": query.release_id, "target_time": target.isoformat(),
            "vehicle_profile_id": vehicle, "road_version": manifest["road_version"],
            "graph_version": manifest["graph_version"], "routing_aoi_version": manifest["routing_aoi_version"],
            "routing_profile_version": manifest["routing_profile_version"],
            "access_build_version": manifest["access_build_version"], "terrain_version": terrain_version,
            "routing_policy_id": manifest["routing_policy_id"], **identity(simulation_id), "run_mode": manifest["run_mode"],
            "route_selection_policy": _ROUTE_SELECTION_POLICY,
            "policy_mode": query.policy_mode, "lookahead_hours": query.lookahead_hours,
            "lookahead_missing": lookahead_missing, "excluded_direction_count": len(closed),
            "excluded_baseline_segments": excluded_baseline_segments,
            "routing_basis": routing_basis,
            "origin": submitted["origin"], "destination": submitted["destination"], "pins": pins,
            "freshness_deadline": manifest["freshness_deadline"].isoformat(),
            "is_stale": manifest["run_mode"] == "operational" and datetime.now(UTC) >= manifest["freshness_deadline"],
            "baseline": baseline, "risk_aware": main, "alternative": alternative,
            "main_matches_baseline": (
                main["ordered_edge_refs"] == baseline["ordered_edge_refs"] if main and baseline else None
            ),
            "alternative_reason": reason, "detour": detour,
        }
