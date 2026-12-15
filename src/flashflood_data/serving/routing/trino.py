"""Bulk read the narrow road exception projection via the Trino statement API."""

import httpx

_FIELDS = (
    "road_edge_id", "direction", "field_status", "hazard_flags", "reason_codes",
    "contributing_basin_ids", "closure_evidence_ids", "evidence_refs",
)


def _sql_string(value):
    return "'" + value.replace("'", "''") + "'"


def read_road_exceptions(client, snapshot, release_id, road_version, target, vehicle):
    query = f"""
        SELECT {", ".join(_FIELDS[:-1])},
               CASE WHEN field_status IS NOT NULL THEN evidence_refs END AS evidence_refs
        FROM lakehouse.gold.road_segment_impact FOR VERSION AS OF {int(snapshot)}
        WHERE release_id = {_sql_string(release_id)}
          AND road_version = {_sql_string(road_version)}
          AND target_time = from_iso8601_timestamp({_sql_string(target.isoformat())})
          AND vehicle_profile_id = {_sql_string(vehicle)}
    """
    response = client.post("/v1/statement", content=query, headers={"X-Trino-User": "floodlakekg"})
    origin = client.base_url
    while True:
        page = response.raise_for_status().json()
        if "error" in page:
            raise RuntimeError(f"Trino road exceptions query failed: {page['error'].get('errorName')}")
        for values in page.get("data", ()):
            yield dict(zip(_FIELDS, values, strict=True))
        if "nextUri" not in page:
            return
        next_url = httpx.URL(page["nextUri"])
        if (
            not next_url.path.startswith("/v1/statement/")
            or (origin.scheme, origin.host, origin.port)
            != (next_url.scheme, next_url.host, next_url.port)
        ):
            raise RuntimeError("Trino returned a result page outside the configured coordinator")
        response = client.get(next_url)
