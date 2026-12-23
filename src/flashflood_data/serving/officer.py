"""Release-pinned administrative and accessibility summaries for coordination."""

import csv
from io import StringIO

from fastapi import APIRouter, Response
from pydantic import AwareDatetime

from flashflood_data.serving.impact.api import Identifier, Repository
from flashflood_data.serving.impact.repository import UnknownRelease
from flashflood_data.serving.trino import TrinoTableMissing, sql_text

router = APIRouter(prefix="/api/v1/officer")
_ADMIN = "bronze.admin_boundary_raw"
_ACCESS = "gold.release_settlement_accessibility"
_POINT = "silver.road_access_point"
_BASINS = "silver.dim_basin"
_ASSESSMENT = "gold.basin_flood_assessment"
_IMPACT = "gold.basin_impact"


def published_context(repository, release_id, target_time):
    release = repository.get(release_id)
    target = release.target(target_time)
    if release.run_mode == "simulation":
        raise UnknownRelease("Kết quả mô phỏng dùng màn hình riêng.")
    return release, target


@router.get("/briefing")
def briefing(repository: Repository, release_id: Identifier, target_time: AwareDatetime):
    release, target = published_context(repository, release_id, target_time)
    refs = [ref.iceberg_snapshot_id for ref in release.input_snapshot_refs if ref.table_name == _ADMIN]
    context = {"release_id": release_id, "target_time": target.isoformat(), "basin_version": release.basin_version}
    try:
        if not refs:
            history = repository.trino.query('''
                SELECT snapshot_id FROM lakehouse.bronze."admin_boundary_raw$history"
                ORDER BY made_current_at DESC LIMIT 1
            ''', max_rows=1)
            refs = [int(row["snapshot_id"]) for row in history]
        if len(refs) != 1:
            return {**context, "status": "NO_DATA", "rows": []}
        admin_snapshot = refs[0]
        sets = ", ".join(map(sql_text, release.assessment_set_ids))
        rows = repository.trino.query(f"""
            WITH admin AS (
                SELECT source_feature_id AS admin_id,
                       json_extract_scalar(source_fields_json, '$.a03_ten') AS name,
                       ST_GeomFromBinary(geometry_wkb) AS geom
                FROM lakehouse.{_ADMIN} FOR VERSION AS OF {admin_snapshot}
                WHERE source_id = 'sonla_admin_2025' AND quality_status IN ('passed','warning')
                  AND crs = 'EPSG:4326' AND geometry_wkb IS NOT NULL
            ), assessed AS (
                SELECT b.basin_id, ST_GeomFromBinary(b.geometry_wkb) AS geom,
                    CASE WHEN (a.data_status = 'OK' AND a.priority_level IN ('PRIORITY_REVIEW', 'NOT_FLAGGED'))
                           OR (a.data_status IN ('OK','PARTIAL') AND a.priority_level = 'MONITOR')
                         THEN a.priority_level ELSE 'UNKNOWN' END AS level
                FROM lakehouse.{_IMPACT} FOR VERSION AS OF {release.snapshot(_IMPACT, output=True)} i
                JOIN lakehouse.{_BASINS} FOR VERSION AS OF {release.snapshot(_BASINS)} b
                  ON b.basin_id = i.basin_id AND b.basin_version = i.basin_version
                LEFT JOIN lakehouse.{_ASSESSMENT} FOR VERSION AS OF {release.snapshot(_ASSESSMENT)} a
                  ON i.basin_id = a.basin_id AND i.basin_version = a.basin_version AND i.target_time = a.target_time
                  AND a.window_hours = 3 AND a.assessment_set_id IN ({sets})
                WHERE {repository._impact_filter(release, target)} AND b.crs = 'EPSG:4326'
            )
            SELECT admin_id, name, array_sort(array_agg(DISTINCT basin_id)) AS basin_ids,
                count(DISTINCT IF(level = 'PRIORITY_REVIEW', basin_id, NULL)) AS priority_count,
                count(DISTINCT IF(level = 'MONITOR', basin_id, NULL)) AS monitor_count,
                count(DISTINCT IF(level = 'NOT_FLAGGED', basin_id, NULL)) AS not_flagged_count,
                count(DISTINCT IF(level = 'UNKNOWN', basin_id, NULL)) AS unknown_count,
                array_sort(array_agg(DISTINCT basin_id) FILTER (WHERE level = 'PRIORITY_REVIEW')) AS priority_basin_ids,
                array_sort(array_agg(DISTINCT basin_id) FILTER (WHERE level = 'MONITOR')) AS monitor_basin_ids
            FROM admin JOIN assessed ON ST_Intersects(admin.geom, assessed.geom)
            WHERE ST_Area(ST_Intersection(admin.geom, assessed.geom)) > 0
            GROUP BY admin_id, name ORDER BY priority_count DESC, monitor_count DESC, admin_id
        """, max_rows=500)
    except TrinoTableMissing:
        return {**context, "status": "NO_DATA", "rows": []}
    return {**context, "status": "OK" if rows else "NO_DATA", "rows": rows, "admin_snapshot": str(admin_snapshot),
            "admin_is_release_pinned": refs[0] in {ref.iceberg_snapshot_id for ref in release.input_snapshot_refs if ref.table_name == _ADMIN}}


@router.get("/briefing.csv")
def export_briefing(repository: Repository, release_id: Identifier, target_time: AwareDatetime):
    result = briefing(repository, release_id, target_time)
    if result["status"] != "OK":
        raise UnknownRelease("Chưa có thống kê địa bàn để xuất.")
    buffer = StringIO()
    writer = csv.writer(buffer)
    writer.writerow(["release_id", "target_time", "admin_snapshot", "admin_id", "name", "basin_ids",
                     "priority_count", "monitor_count", "unknown_count", "not_flagged_count"])

    def cell(value):
        text = str(value or "")
        return "'" + text if text.lstrip().startswith(("=", "+", "-", "@")) else text

    for row in result["rows"]:
        writer.writerow([cell(result["release_id"]), result["target_time"], result["admin_snapshot"],
                         cell(row["admin_id"]), cell(row["name"]), " ".join(row["basin_ids"]),
                         row["priority_count"], row["monitor_count"], row["unknown_count"], row["not_flagged_count"]])
    return Response("\ufeff" + buffer.getvalue(), media_type="text/csv",
                    headers={"Content-Disposition": 'attachment; filename="son-la-briefing.csv"'})


@router.get("/accessibility")
def accessibility(repository: Repository, release_id: Identifier, target_time: AwareDatetime):
    release, target = published_context(repository, release_id, target_time)
    context = {"release_id": release_id, "target_time": target.isoformat()}
    if not any(ref.table_name == _ACCESS for ref in release.output_snapshot_refs):
        return {**context, "status": "NO_DATA", "rows": []}
    rows = repository.trino.query(f"""
        SELECT destination_group, vehicle_profile_id, access_status,
               count(DISTINCT access_point_id) AS settlement_count,
               count(delta_travel_time_s) AS compared_eta_count,
               approx_percentile(delta_travel_time_s, 0.5) AS median_delta_travel_time_s
        FROM lakehouse.{_ACCESS} FOR VERSION AS OF {release.snapshot(_ACCESS, output=True)}
        WHERE release_id = {sql_text(release_id)}
          AND target_time = from_iso8601_timestamp({sql_text(target.isoformat())})
        GROUP BY 1,2,3 ORDER BY 1,2,3
    """, max_rows=150)
    point_refs = [ref.iceberg_snapshot_id for ref in release.input_snapshot_refs if ref.table_name == _POINT]
    if rows and len(point_refs) == 1:
        points = repository.trino.query(f"""
            SELECT p.access_point_id, p.name, a.destination_group, a.vehicle_profile_id, a.access_status,
                   ST_X(ST_GeomFromBinary(p.geometry_wkb)) AS lon, ST_Y(ST_GeomFromBinary(p.geometry_wkb)) AS lat
            FROM lakehouse.{_ACCESS} FOR VERSION AS OF {release.snapshot(_ACCESS, output=True)} a
            JOIN lakehouse.{_POINT} FOR VERSION AS OF {point_refs[0]} p ON p.access_point_id = a.access_point_id
              AND p.road_version = {sql_text(release.road_version)}
              AND p.access_build_version = {sql_text(release.access_build_version)}
            WHERE a.release_id = {sql_text(release_id)}
              AND a.target_time = from_iso8601_timestamp({sql_text(target.isoformat())})
              AND a.access_status IN ('POTENTIAL_LOSS_OF_ACCESS', 'DETOUR', 'UNKNOWN_SCOPE', 'BASELINE_DISCONNECTED')
              AND p.point_type = 'settlement' AND p.crs = 'EPSG:4326' AND p.geometry_wkb IS NOT NULL
            ORDER BY a.destination_group, a.vehicle_profile_id, p.access_point_id
            LIMIT 2001
        """, max_rows=2001)
    else:
        points = []
    return {**context, "status": "OK" if rows else "NO_DATA", "rows": rows,
            "points": points[:2000], "map_truncated": len(points) > 2000}
