"""Versioned Sơn La boundaries shared by the map and officer briefing."""

from functools import lru_cache

from flashflood_data.serving.trino import sql_text

ADMIN_TABLE = "bronze.admin_boundary_raw"


def admin_snapshot(trino, release):
    pins = [ref.iceberg_snapshot_id for ref in release.input_snapshot_refs
            if ref.table_name == ADMIN_TABLE] if release else []
    if pins:
        return (pins[0], True) if len(pins) == 1 else (None, False)
    rows = trino.query('''
        SELECT snapshot_id FROM lakehouse.bronze."admin_boundary_raw$history"
        ORDER BY made_current_at DESC LIMIT 1
    ''', max_rows=1)
    return (int(rows[0]["snapshot_id"]), False) if rows else (None, False)


def admin_geometry_sql(snapshot):
    return f"""
        SELECT source_feature_id AS admin_id,
               json_extract_scalar(source_fields_json, '$.a03_ten') AS name,
               ST_GeomFromBinary(geometry_wkb) AS geom
        FROM lakehouse.{ADMIN_TABLE} FOR VERSION AS OF {snapshot}
        WHERE source_id = 'sonla_admin_2025' AND quality_status IN ('passed','warning')
          AND crs = 'EPSG:4326' AND geometry_wkb IS NOT NULL
    """


@lru_cache(maxsize=32)
def commune_membership(trino, basin_version, basin_snapshot, boundary_snapshot):
    return trino.query(f"""
        WITH admin AS ({admin_geometry_sql(boundary_snapshot)}),
        basins AS (
            SELECT basin_id, ST_GeomFromBinary(geometry_wkb) AS geom
            FROM lakehouse.silver.dim_basin FOR VERSION AS OF {basin_snapshot}
            WHERE basin_version = {sql_text(basin_version)} AND hydrobasins_level = 12
              AND crs = 'EPSG:4326' AND geometry_wkb IS NOT NULL
        )
        SELECT admin_id, name, array_sort(array_agg(DISTINCT basin_id)) AS basin_ids
        FROM admin JOIN basins ON ST_Intersects(admin.geom, basins.geom)
        WHERE ST_Area(ST_Intersection(admin.geom, basins.geom)) > 0
        GROUP BY admin_id, name ORDER BY name, admin_id
    """, max_rows=500)
