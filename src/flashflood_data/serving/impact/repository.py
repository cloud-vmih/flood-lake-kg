"""Read basin results from a single published release and its Iceberg snapshots."""

import json
from datetime import UTC, datetime
from typing import Literal

from pydantic import AwareDatetime, BaseModel, Field, Json, model_validator

from flashflood_data.serving.simulation_scope import matches
from flashflood_data.serving.trino import (
    ServingUnavailable,
    TrinoLegacyReleaseSchema,
    TrinoReader,
    sql_text,
)
from flashflood_data.shared.assessment_windows import AssessmentWindowRef, validate_window_refs
from flashflood_data.shared.basin_scope import assessment_scope_id

_MANIFEST = "lakehouse.meta.risk_release_manifest"
_ASSESSMENT = "gold.basin_flood_assessment"
_IMPACT = "gold.basin_impact"
_BASIN = "silver.dim_basin"
_PROJECTION = """
    release_id, scope_id, run_mode, product_view, generation,
    transform(target_times, t -> to_iso8601(t)) AS target_times,
    to_iso8601(as_of_time) AS as_of_time,
    to_iso8601(road_status_time) AS road_status_time,
    to_iso8601(published_at) AS published_at,
    to_iso8601(freshness_deadline) AS freshness_deadline,
    assessment_set_ids, basin_version, graph_version, road_version, routing_aoi_version,
    routing_profile_version, access_build_version, routing_policy_id,
    input_snapshot_refs, output_snapshot_refs, coverage_summary
"""


class UnknownRelease(LookupError):
    """No published entry matches the requested context."""


class SnapshotRef(BaseModel):
    table_name: str
    iceberg_snapshot_id: int = Field(gt=0, strict=True)


class Release(BaseModel):
    release_id: str
    scope_id: str
    run_mode: Literal["operational", "retrospective", "simulation"]
    simulation_id: str | None = None
    product_view: str
    generation: int
    target_times: tuple[AwareDatetime, ...] = Field(min_length=1)
    as_of_time: AwareDatetime
    road_status_time: AwareDatetime
    published_at: AwareDatetime
    freshness_deadline: AwareDatetime
    assessment_set_ids: tuple[str, ...] = Field(min_length=1)
    assessment_window_refs: Json[tuple[AssessmentWindowRef, ...]] | None = None
    basin_version: str
    graph_version: str
    road_version: str
    routing_aoi_version: str
    routing_profile_version: str
    access_build_version: str
    routing_policy_id: str
    input_snapshot_refs: Json[tuple[SnapshotRef, ...]]
    output_snapshot_refs: Json[tuple[SnapshotRef, ...]]
    coverage_summary: Json[dict]

    @model_validator(mode="after")
    def check_assessment_windows(self):
        validate_window_refs(self.assessment_window_refs, self.target_times, self.assessment_set_ids, self.run_mode)
        return self

    def available_assessment_windows(self, target: datetime) -> list[int]:
        if self.assessment_window_refs is None:
            return [3]
        return sorted(ref.window_hours for ref in self.assessment_window_refs if ref.target_time == target)

    def assessment_sets(self, target: datetime, window_hours: int | None = None) -> tuple[str, ...]:
        if self.assessment_window_refs is None:
            return self.assessment_set_ids if window_hours in (None, 3) else ()
        return tuple(
            ref.assessment_set_id for ref in self.assessment_window_refs
            if ref.target_time == target and (window_hours is None or ref.window_hours == window_hours)
        )

    def snapshot(self, table: str, *, output: bool = False) -> int:
        refs = self.output_snapshot_refs if output else self.input_snapshot_refs
        ids = [ref.iceberg_snapshot_id for ref in refs if ref.table_name == table]
        if len(ids) != 1:
            raise ServingUnavailable("Release is missing a unique snapshot reference")
        return ids[0]

    def target(self, value: datetime | None) -> datetime:
        if value is None and len(self.target_times) == 1:
            return self.target_times[0]
        if value is None or value not in self.target_times:
            raise UnknownRelease("Target does not belong to the published release")
        return value.astimezone(UTC)

    def status_at(self, now: datetime) -> str:
        if self.run_mode == "operational" and now >= self.freshness_deadline:
            return "STALE"
        return "PUBLISHED"


class ReleaseRepository:
    def __init__(self, trino: TrinoReader, simulation_id: str | None = None, authorize_scope=None, published=None):
        self.simulation_id = simulation_id
        self.trino = trino
        self.authorize_scope = authorize_scope or (lambda _scope: None)
        self.published = published or (lambda _id, _product: True)

    def ready(self) -> None:
        self.trino.query(f"SELECT release_id FROM {_MANIFEST} LIMIT 1", max_rows=1)

    def _manifest_rows(self, where: str, *, max_rows: int, version: int | None = None,
                       include_simulation: bool = False) -> list[dict]:
        source = _MANIFEST if version is None else f"{_MANIFEST} FOR VERSION AS OF {version}"
        projection = _PROJECTION + (", simulation_id" if include_simulation else "")
        try:
            return self.trino.query(
                f"SELECT {projection}, assessment_window_refs FROM {source} {where}", max_rows=max_rows,
            )
        except TrinoLegacyReleaseSchema:
            return self.trino.query(f"SELECT {projection} FROM {source} {where}", max_rows=max_rows)

    def latest(self, scope_id: str, run_mode: str, product_view: str) -> Release | None:
        self.authorize_scope(scope_id)
        if self.simulation_id is not None or run_mode not in ("operational", "retrospective"):
            raise UnknownRelease("Unavailable release mode")
        rows = self._manifest_rows(f"""
            WHERE status = 'PUBLISHED' AND scope_id = {sql_text(scope_id)}
              AND run_mode = {sql_text(run_mode)} AND product_view = {sql_text(product_view)}
            ORDER BY array_max(target_times) DESC, generation DESC, published_at DESC, release_id
            LIMIT 1
        """, max_rows=1)
        release = Release.model_validate(rows[0]) if rows else None
        return release if release and self.published(release.release_id, release.product_view) else None

    def get(self, release_id: str) -> Release:
        if self.simulation_id is not None:
            return self.get_simulation(self.simulation_id, release_id)
        return self._pinned(release_id, None)

    def get_simulation(self, simulation_id: str, release_id: str) -> Release:
        if not matches("simulation", simulation_id, simulation_id):
            raise UnknownRelease("Simulation unavailable")
        return self._pinned(release_id, simulation_id)

    def _pinned(self, release_id, sid):
        scope = "run_mode IN ('operational', 'retrospective')"
        if sid is not None:
            scope = f"run_mode = 'simulation' AND simulation_id = {sql_text(sid)}"
        rows = self._manifest_rows(f"""
            WHERE status = 'PUBLISHED' AND release_id = {sql_text(release_id)} AND {scope}
            LIMIT 2
        """, max_rows=2, include_simulation=sid is not None)
        if not rows or not matches(rows[0]["run_mode"], rows[0].get("simulation_id"), sid):
            raise UnknownRelease("Release ID is unavailable")
        if len(rows) > 1:
            raise ServingUnavailable("Release ID is duplicated")
        release = Release.model_validate(rows[0])
        self.authorize_scope(release.scope_id)
        if not self.published(release.release_id, release.product_view):
            raise UnknownRelease("Release không có trong cổng công khai.")
        return release

    def at_hour(self, scope_id: str, target: datetime) -> Release | None:
        self.authorize_scope(scope_id)
        if self.simulation_id is not None:
            raise UnknownRelease("Select a simulation frame explicitly")
        rows = self._manifest_rows(f"""
            WHERE status = 'PUBLISHED' AND scope_id = {sql_text(scope_id)}
              AND run_mode IN ('operational', 'retrospective') AND product_view = 'CURRENT'
              AND contains(target_times, from_iso8601_timestamp({sql_text(target.isoformat())}))
            ORDER BY CASE WHEN run_mode = 'operational' THEN 0 ELSE 1 END,
                     generation DESC, published_at DESC, release_id
            LIMIT 1
        """, max_rows=1)
        release = Release.model_validate(rows[0]) if rows else None
        return release if release and self.published(release.release_id, release.product_view) else None

    def replay_releases(self, release_ids: set[str], snapshot: int) -> dict[str, Release]:
        values = ", ".join(map(sql_text, sorted(release_ids)))
        rows = self._manifest_rows(f"""
            WHERE status = 'PUBLISHED' AND run_mode = 'retrospective' AND release_id IN ({values}) LIMIT 73
        """, max_rows=73, version=snapshot)
        releases = {row["release_id"]: Release.model_validate(row) for row in rows}
        if (len(releases) != len(rows) or releases.keys() != release_ids
                or any(row.run_mode != "retrospective" for row in releases.values())):
            raise ServingUnavailable("Replay releases do not match the pinned manifest")
        for release in releases.values():
            self.authorize_scope(release.scope_id)
        return releases

    @staticmethod
    def _impact_filter(release: Release, target: datetime) -> str:
        return (
            f"i.release_id = {sql_text(release.release_id)} "
            f"AND i.basin_version = {sql_text(release.basin_version)} "
            f"AND i.target_time = from_iso8601_timestamp({sql_text(target.isoformat())})"
        )

    def basin_scope(self, scope_id: str, release: Release | None = None, *, geometry: bool = False) -> dict:
        self.authorize_scope(scope_id)
        if release is not None and release.scope_id != scope_id:
            raise UnknownRelease("Release does not belong to this basin scope")
        if release:
            snapshot = release.snapshot(_BASIN)
            condition = f"basin_version = {sql_text(release.basin_version)}"
        else:
            refs = self.trino.query("""
                SELECT snapshot_id FROM lakehouse.silver."dim_basin$history"
                ORDER BY made_current_at DESC LIMIT 1
            """, max_rows=1)
            if not refs:
                raise UnknownRelease("Basin geometry is unavailable")
            snapshot = int(refs[0]["snapshot_id"])
            condition = "valid_to IS NULL"
        projection = "basin_id, basin_version"
        if geometry:
            projection += """, crs, basin_area_km2, upstream_area_km2, next_down_id,
                to_geojson_geometry(ST_GeomFromBinary(geometry_wkb)) AS geometry_json"""
        rows = self.trino.query(f"""
            SELECT {projection}
            FROM lakehouse.{_BASIN} FOR VERSION AS OF {snapshot}
            WHERE {condition} AND hydrobasins_level = 12 ORDER BY basin_id
        """, max_rows=5000)
        versions = {row["basin_version"] for row in rows}
        basin_ids = {row["basin_id"] for row in rows}
        if not rows or len(versions) != 1 or len(basin_ids) != len(rows):
            raise ServingUnavailable("Basin scope is missing or duplicated")
        [version] = versions
        if assessment_scope_id(version, basin_ids) != scope_id:
            raise UnknownRelease("Basin scope is unavailable")
        return {"basin_version": version, "snapshot_id": snapshot, "rows": rows}

    @staticmethod
    def basin_features(rows: list[dict]) -> list[dict]:
        features = []
        for row in rows:
            geometry = row.get("geometry_json")
            if row.get("crs") != "EPSG:4326" or not geometry:
                raise ServingUnavailable("Published basin geometry is unavailable")
            properties = {key: value for key, value in row.items() if key not in ("geometry_json", "crs")}
            features.append({
                "type": "Feature", "id": row["basin_id"],
                "geometry": json.loads(geometry), "properties": properties,
            })
        return features

    def basin_map(self, release: Release, target: datetime, window_hours: int = 3) -> list[dict]:
        set_ids = release.assessment_sets(target, window_hours)
        predicate = "FALSE"
        if set_ids:
            sets = ", ".join(map(sql_text, set_ids))
            predicate = f"a.assessment_set_id IN ({sets})"
        rows = self.trino.query(f"""
            SELECT i.basin_id, b.crs, b.basin_area_km2, b.upstream_area_km2, b.next_down_id,
                   i.impact_status, a.priority_level, a.data_status,
                   a.priority_rank, a.ranking_ratio, a.excess_ratio, a.runoff_ratio, a.arc_class,
                   a.cn_base, a.cn_selected, a.cn_fallback, a.soil_moisture_at_event_start,
                   a.rainfall_mm, a.excess_rainfall_mm, a.runoff_mm,
                   a.rain_ratio, a.reason_codes, a.calibration_status, a.threshold_version,
                   i.population_estimate, i.facility_count,
                   to_geojson_geometry(ST_GeomFromBinary(b.geometry_wkb)) AS geometry_json
            FROM lakehouse.{_IMPACT} FOR VERSION AS OF {release.snapshot(_IMPACT, output=True)} i
            LEFT JOIN lakehouse.{_BASIN} FOR VERSION AS OF {release.snapshot(_BASIN)} b
                ON i.basin_id = b.basin_id AND i.basin_version = b.basin_version
            LEFT JOIN lakehouse.{_ASSESSMENT} FOR VERSION AS OF {release.snapshot(_ASSESSMENT)} a
                ON i.basin_id = a.basin_id AND i.basin_version = a.basin_version
                AND a.target_time = i.target_time AND a.window_hours = {int(window_hours)}
                AND {predicate}
            WHERE {self._impact_filter(release, target)}
            ORDER BY i.basin_id
        """, max_rows=5000)
        if not rows or len({row["basin_id"] for row in rows}) != len(rows):
            raise ServingUnavailable("Unable to verify basin coverage for this release")
        return self.basin_features(rows)

    def basin_rainfall(self, release: Release, target: datetime, window_hours: int) -> list[dict]:
        """Read published rainfall without materializing basin geometry."""
        self.authorize_scope(release.scope_id)
        set_ids = release.assessment_sets(target, window_hours)
        if not set_ids:
            return []
        sets = ", ".join(map(sql_text, set_ids))
        rows = self.trino.query(f"""
            SELECT i.basin_id, a.rainfall_mm, a.assessment_id
            FROM lakehouse.{_IMPACT} FOR VERSION AS OF {release.snapshot(_IMPACT, output=True)} i
            LEFT JOIN lakehouse.{_ASSESSMENT} FOR VERSION AS OF {release.snapshot(_ASSESSMENT)} a
                ON i.basin_id = a.basin_id AND i.basin_version = a.basin_version
                AND a.target_time = i.target_time AND a.window_hours = {int(window_hours)}
                AND a.assessment_set_id IN ({sets})
            WHERE {self._impact_filter(release, target)}
            ORDER BY i.basin_id
        """, max_rows=5000)
        if (not rows or len({row["basin_id"] for row in rows}) != len(rows)
                or any(row["assessment_id"] is None for row in rows)):
            raise ServingUnavailable("Unable to verify rainfall coverage for this release")
        return rows

    def basin_detail(self, release: Release, target: datetime, basin_id: str) -> dict:
        impact_rows = self.trino.query(f"""
            SELECT i.basin_id, i.assessment_id, i.impact_status, i.population_estimate,
                   i.population_coverage_ratio, i.facility_count, i.facility_ids, i.crossing_count, i.road_length_m,
                   i.reason_codes, i.coverage_summary, i.evidence_refs
            FROM lakehouse.{_IMPACT} FOR VERSION AS OF {release.snapshot(_IMPACT, output=True)} i
            WHERE {self._impact_filter(release, target)} AND i.basin_id = {sql_text(basin_id)}
            LIMIT 2
        """, max_rows=2)
        if not impact_rows:
            raise UnknownRelease("Basin does not belong to the published release")
        if len(impact_rows) > 1:
            raise ServingUnavailable("Duplicate basin impacts in the published snapshot")
        impact = impact_rows[0]
        sets = ", ".join(map(sql_text, release.assessment_sets(target)))
        windows = self.trino.query(f"""
            SELECT assessment_id, assessment_set_id, window_hours, cn_base, cn_selected, arc_class, cn_fallback,
                   soil_moisture_at_event_start, rainfall_mm, excess_rainfall_mm, runoff_mm,
                   rain_reference_mm, rain_ratio, excess_ratio, runoff_ratio,
                   priority_level, priority_rank, ranking_ratio, data_status,
                   quality_status, calibration_status, threshold_version, reason_codes,
                   rain_reference_id, excess_threshold_ref_id, runoff_threshold_ref_id,
                   source_refs, coverage_by_signal
            FROM lakehouse.{_ASSESSMENT} FOR VERSION AS OF {release.snapshot(_ASSESSMENT)}
            WHERE assessment_set_id IN ({sets}) AND basin_id = {sql_text(basin_id)}
              AND basin_version = {sql_text(release.basin_version)}
              AND target_time = from_iso8601_timestamp({sql_text(target.isoformat())})
            ORDER BY window_hours
        """, max_rows=9)
        if impact["assessment_id"] and not any(
            row["assessment_id"] == impact["assessment_id"] and row["window_hours"] == 3 for row in windows
        ):
            raise ServingUnavailable("Pinned Gold assessment is missing")
        for key in ("coverage_summary", "evidence_refs"):
            impact[key] = json.loads(impact[key])
        for window in windows:
            raw_refs = window.pop("source_refs", None)
            source_refs = json.loads(raw_refs) if raw_refs else {}
            classification = source_refs.get("classification", {})
            signals = classification.get("signals", {})
            window["thresholds_mm"] = {
                signal: ((signals.get(signal) or {}).get("threshold") or {}).get("value_mm")
                for signal in ("excess_rainfall_mm", "runoff_mm")
            }
            window["coverage_by_signal"] = json.loads(window["coverage_by_signal"]) if window.get("coverage_by_signal") else {}
            window["weather_sources"] = {
                signal: sorted({
                    hour[signal]["source_id"] for hour in source_refs.get("hours", ())
                    if hour.get(signal) and hour[signal].get("source_id")
                })
                for signal in ("rainfall", "runoff")
            }
            if release.run_mode == "simulation":
                if (classification.get("simulation_id") != release.simulation_id
                        or classification.get("graph_version") != release.graph_version):
                    raise ServingUnavailable("Mismatched simulation evidence")
                window["thresholds_mm"]["excess_rainfall_mm"] = classification["excess"]["threshold_mm"]
                window["weather_sources"]["rainfall"] = [classification["source"]]
                window["threshold_version"] = classification["threshold_version"]
                window["reference_status"] = classification["reference_status"]
            if classification.get("policy_id") == "pdir-rainfall-excess-trial-v1":
                window["thresholds_mm"]["excess_rainfall_mm"] = classification["excess"]["threshold_mm"]
                window["weather_sources"]["rainfall"] = [source_refs["weather_profile"][0]]
                window["reference_set_id"] = classification["reference_set_id"]
        return {
            "impact": impact, "assessments": windows,
            "missing_window_hours": sorted({1, 3, 6} - {row["window_hours"] for row in windows}),
        }
