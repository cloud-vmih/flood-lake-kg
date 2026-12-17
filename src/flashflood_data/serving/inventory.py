"""Read the published Silver inventory for the dashboard's Sơn La reference tabs."""

from typing import Literal

from fastapi import APIRouter

from flashflood_data.serving.impact.api import Identifier, Repository
from flashflood_data.serving.trino import ServingUnavailable, sql_text

router = APIRouter(prefix="/api/v1/map")
Section = Literal["population", "rivers", "roads", "facilities"]


def _published(trino, job, tables):
    outputs = [f"TRY_CAST(json_extract_scalar(metrics_json, '$.output_snapshots[\"{name}\"]') AS BIGINT)"
               for name in tables]
    aliases = [f"pin{index}" for index in range(len(outputs))]
    select = ", ".join(f"{expr} AS {alias}" for expr, alias in zip(outputs, aliases, strict=True))
    rows = trino.query(f"""
        SELECT {select}, json_extract_scalar(metrics_json, '$.build_signature') AS signature,
               json_extract_scalar(metrics_json, '$.build_metadata.river_version') AS river_version,
               json_extract_scalar(metrics_json, '$.build_metadata.road_version') AS road_version
        FROM lakehouse.meta.pipeline_runs
        WHERE job_name = {sql_text(job)} AND status IN ('succeeded', 'succeeded_with_warning')
          AND {" AND ".join(expr + " IS NOT NULL" for expr in outputs)}
        ORDER BY finished_at DESC, pipeline_run_id LIMIT 2
    """, max_rows=2)
    if not rows:
        return None
    row = rows[0]
    def pin(snapshot, alias, table):
        return f"lakehouse.{table} FOR VERSION AS OF {int(snapshot[alias])}"

    return {**row, **{table: pin(row, alias, table) for table, alias in zip(tables, aliases, strict=True)},
            "previous": {table: pin(rows[1], alias, table) for table, alias in zip(tables, aliases, strict=True)
                         if len(rows) > 1 and rows[1][alias] != row[alias]}}


@router.get("/inventory/{section}")
def inventory(repository: Repository, scope_id: Identifier, section: Section):
    context = repository.basin_scope(scope_id)
    version = sql_text(context["basin_version"])
    trino = repository.trino
    if section == "population":
        table = "silver.population_by_admin"
        pins = _published(trino, "silver_population", (table,))
        if not pins:
            return {"section": section, "basin_version": context["basin_version"], "rows": []}
        sql = f"""
            SELECT admin_name AS label, population_count, coverage_fraction, reference_year
            FROM {pins[table]}
            WHERE boundary_set='sonla_2025' AND admin_level='commune'
              AND build_signature = {sql_text(pins['signature'])}
            ORDER BY population_count DESC NULLS LAST, admin_name
        """
        limit = 100
    elif section == "facilities":
        assets, links = "silver.dim_facility", "silver.facility_basin"
        pins = _published(trino, "silver_facilities", (assets, links))
        sql = f"""
            SELECT facility_type AS label, count(DISTINCT a.facility_id) AS count
            FROM {pins[assets] if pins else assets} a
            JOIN {pins[links] if pins else links} b
              ON a.facility_id = b.facility_id AND a.facility_version = b.facility_version
            WHERE b.basin_version = {version} AND a.is_current
            GROUP BY 1 ORDER BY count DESC, label
        """
        limit = 80
    else:
        if section == "rivers":
            job, network, links = "silver_river_network", "silver.dim_river_reach", "silver.river_basin"
            identity, label, total, inside, divisor = (
                "river_reach_id, river_version", "COALESCE(NULLIF(trim(a.river_name), ''), 'Chưa có tên')",
                "a.length_km", "b.length_inside_km", 1,
            )
        else:
            job, network, links = "silver_road_network", "silver.dim_road_edge", "silver.road_basin"
            identity, label, total, inside, divisor = (
                "road_edge_id, road_version", "COALESCE(NULLIF(a.highway_class, ''), 'Chưa phân loại')",
                "a.length_m", "b.length_inside_m", 1000,
            )
        pins = _published(trino, job, (network, links))
        entity_id, version_key = identity.split(", ")
        keys = f"a.{entity_id}, a.{version_key}"
        network_version = pins[version_key] if pins else None
        if pins and not network_version:
            versions = trino.query(f"""
                SELECT DISTINCT {version_key} FROM {pins[links]}
                WHERE basin_version = {version} LIMIT 2
            """, max_rows=2)
            previous = pins["previous"].get(links)
            if len(versions) > 1 and previous:
                versions = trino.query(f"""
                    SELECT {version_key} FROM (
                        SELECT {version_key} FROM {pins[links]} WHERE basin_version = {version}
                        EXCEPT
                        SELECT {version_key} FROM {previous} WHERE basin_version = {version}
                    ) LIMIT 2
                """, max_rows=2)
            if len(versions) != 1:
                raise ServingUnavailable("The audited inventory has multiple network versions")
            network_version = versions[0][version_key]
        selected_version = f"AND a.{version_key} = {sql_text(network_version)}" if network_version else ""
        sql = f"""
            WITH segments AS (
                SELECT {keys}, {label} AS label,
                       LEAST({total}, SUM({inside})) / {divisor}.0 AS length_km
                FROM {pins[network] if pins else network} a
                JOIN {pins[links] if pins else links} b
                  ON a.{entity_id} = b.{entity_id} AND a.{version_key} = b.{version_key}
                WHERE b.basin_version = {version} AND b.quality_status IN ('passed','warning')
                    {selected_version}
                GROUP BY {keys}, 3, {total}
                HAVING SUM({inside}) > 0
            )
            SELECT label, count(*) AS count, SUM(length_km) AS length_km
            FROM segments GROUP BY 1 ORDER BY length_km DESC, label LIMIT 400
        """
        limit = 400
    rows = trino.query(sql, max_rows=limit) if pins else []
    return {"section": section, "basin_version": context["basin_version"], "rows": rows}
