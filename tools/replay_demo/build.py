"""Build a local retrospective replay bundle using read-only Trino queries."""

import argparse
import hashlib
import json
import subprocess
from collections import defaultdict
from datetime import UTC, datetime, timedelta
from pathlib import Path
from tempfile import NamedTemporaryFile

from shapely import from_wkb, union_all
from shapely.geometry import mapping, shape

from .assessment import assess_series
from .labels import map_admin_labels
from .routing import RoadRouter
from .weather import VARIABLES, basin_hours

ROOT = Path(__file__).resolve().parents[2]
DEFAULT_OUTPUT = ROOT / "dataset" / "replay_demo" / "replay.json"
EVENT_START = "2025-07-25T17:00:00Z"
EVENT_END = "2025-07-27T17:00:00Z"
FIRST = datetime(2025, 7, 24, 17, tzinfo=UTC)
AFTER_LAST = datetime(2025, 7, 28, 17, tzinfo=UTC)
WARMUP = datetime(2025, 7, 18, 0, tzinfo=UTC)
HOUR = timedelta(hours=1)
THRESHOLDS = {"excess_mm": 8.0, "runoff_mm": 3.0}
DRY_RAIN_MM = 0.1
DRY_HOURS = 6
TABLES = (
    "bronze.admin_boundary_raw",
    "bronze.weather_raster_slice",
    "bronze.osm_feature_raw",
    "meta.source_objects",
    "silver.source_grid",
    "silver.grid_basin_weight",
    "silver.dim_basin",
    "silver.basin_curve_number",
    "silver.observed_flood_event",
    "silver.event_basin",
    "silver.event_evidence",
    "silver.flood_event_mention",
    "silver.dim_road_edge",
    "silver.dim_road_node",
    "silver.road_basin",
    "silver.dim_facility",
    "silver.facility_basin",
    "silver.population_by_basin",
)


def quote(value):
    return "'" + value.replace("'", "''") + "'"


def in_list(values):
    return "(" + ", ".join(map(quote, sorted(values))) + ")"


class SnapshotReader:
    def __init__(self):
        selection = []
        for name in TABLES:
            schema, table = name.split(".")
            selection.append(
                f"""SELECT {quote(name)} AS name, snapshot_id FROM (
                    SELECT snapshot_id FROM lakehouse.{schema}."{table}$history"
                    ORDER BY made_current_at DESC, snapshot_id DESC LIMIT 1)"""
            )
        self.snapshots = {
            row["name"]: int(row["snapshot_id"])
            for row in self.query(" UNION ALL ".join(selection))
        }
        if set(self.snapshots) != set(TABLES):
            raise ValueError(f"Missing snapshot for {sorted(set(TABLES) - self.snapshots.keys())}")

    @staticmethod
    def query(sql):
        command = [
            "docker",
            "compose",
            "exec",
            "-T",
            "trino",
            "trino",
            "--output-format",
            "JSON",
            "--execute",
            sql,
        ]
        returncode = subprocess.run(
            command, cwd=ROOT, capture_output=True, text=True, timeout=180, check=False
        )
        if returncode.returncode:
            raise RuntimeError(returncode.stderr.strip() or "Trino query failed")
        rows = [json.loads(line) for line in returncode.stdout.splitlines() if line.strip()]
        for row in rows:
            for name in ("indices", "values", "basin_ids"):
                if name in row:
                    row[name] = json.loads(row[name])
        return rows

    def table(self, name):
        return f"lakehouse.{name} FOR VERSION AS OF {self.snapshots[name]}"


def geometry(encoded, tolerance=0.0):
    geom = from_wkb(bytes.fromhex(encoded))
    if tolerance:
        geom = geom.simplify(tolerance, preserve_topology=True)
    if geom.is_empty:
        raise ValueError("Empty geometry in replay snapshot")
    return geom


def feature(geom, properties):
    return {"type": "Feature", "geometry": mapping(geom), "properties": properties}


def collection(features):
    return {"type": "FeatureCollection", "features": features}


def event_scope(reader):
    table = reader.table
    rows = reader.query(f"""
        SELECT e.flood_event_id, e.event_revision, b.basin_id, b.basin_version,
            m.place_text, e.event_type, e.time_precision, e.footprint_verified
        FROM {table("silver.observed_flood_event")} e
        JOIN {table("silver.event_basin")} b
            ON e.flood_event_id=b.flood_event_id AND e.event_revision=b.event_revision
        JOIN {table("silver.event_evidence")} v
            ON e.flood_event_id=v.flood_event_id AND e.event_revision=v.event_revision
        JOIN {table("silver.flood_event_mention")} m ON v.mention_id=m.mention_id
        WHERE e.is_current AND e.review_status='accepted'
          AND e.start_time=from_iso8601_timestamp('{EVENT_START}')
          AND e.end_time=from_iso8601_timestamp('{EVENT_END}')
        ORDER BY e.flood_event_id, b.basin_id, m.place_text
    """)
    versions = {row["basin_version"] for row in rows}
    if len(versions) != 1:
        raise ValueError("Expected accepted event links with one compatible basin version")
    return rows, versions.pop()


def read_basins(reader, version, linked):
    table = reader.table
    ver = quote(version)
    rows = reader.query(f"""
        WITH cn AS (
            SELECT basin_id, cn_ii,
                 row_number() OVER (PARTITION BY basin_id ORDER BY cn_build_version DESC) AS rank
            FROM {table("silver.basin_curve_number")}
            WHERE basin_version={ver} AND method_version='native-overlay-tr55-v3'
              AND build_scope='study_area'
        ), pop AS (
            SELECT basin_id, population_count, reference_year, coverage_fraction,
                row_number() OVER (PARTITION BY basin_id
                    ORDER BY reference_year DESC, population_version DESC, build_signature DESC) AS rank
            FROM {table("silver.population_by_basin")} WHERE basin_version={ver}
        )
        SELECT b.basin_id, b.basin_version, b.next_down_id AS downstream_id,
            to_hex(b.geometry_wkb) AS wkb, cn.cn_ii AS cn,
            pop.population_count AS population, pop.reference_year AS population_year,
            pop.coverage_fraction AS population_coverage
        FROM {table("silver.dim_basin")} b
        LEFT JOIN cn ON b.basin_id=cn.basin_id AND cn.rank=1
        LEFT JOIN pop ON b.basin_id=pop.basin_id AND pop.rank=1
        WHERE b.basin_version={ver} AND b.crs='EPSG:4326'
        ORDER BY b.basin_id
    """)
    if not linked <= {row["basin_id"] for row in rows}:
        raise ValueError("Replay basin geometry is incomplete")
    return [
        feature(
            geometry(row.pop("wkb"), 0.00035),
            {
                **row,
                "event_linked": row["basin_id"] in linked,
            },
        )
        for row in rows
    ]


def read_admin_labels(reader, basins, event_places):
    table = reader.table
    rows = reader.query(f"""
        SELECT id, source, fields, wkb FROM (
            SELECT b.source_feature_id AS id, b.source_id AS source,
                b.source_fields_json AS fields, to_hex(b.geometry_wkb) AS wkb,
                row_number() OVER (PARTITION BY b.source_id,b.source_feature_id
                    ORDER BY o.retrieved_at DESC, b.object_id DESC) AS rank
            FROM {table("bronze.admin_boundary_raw")} b
            JOIN {table("meta.source_objects")} o ON b.object_id=o.object_id
            WHERE b.crs='EPSG:4326' AND b.quality_status IN ('passed','warning')
              AND o.status='available' AND (
                (b.source_id='sonla_admin_2025'
                    AND json_extract_scalar(b.source_fields_json,'$.a04_tentinh')='Tỉnh Sơn La')
                OR (b.source_id='gadm_vnm_4_1'
                    AND json_extract_scalar(b.source_fields_json,'$.NAME_1')='Sơn La'
                    AND regexp_like(b.source_feature_id,'^VNM[.][0-9]+[.][0-9]+_'))
              )
        ) WHERE rank=1 ORDER BY source,id
    """)
    scope = union_all([shape(basin["geometry"]) for basin in basins])
    return map_admin_labels(rows, scope, event_places)


def read_weather(reader, version, basin_ids):
    table = reader.table
    rows = reader.query(f"""
        WITH ranked AS (
            SELECT to_iso8601(w.valid_time AT TIME ZONE 'UTC') AS hour, w.variable,
                w.unit, w.source_cycle_id AS cycle, w.source_grid_version AS grid,
                w.spatial_scope_id AS scope, w.source_revision AS revision, w.slice_id,
                w.object_id, w.cell_indices AS indices, w."values" AS cell_values,
                row_number() OVER (PARTITION BY w.valid_time, w.variable
                    ORDER BY cardinality(w.cell_indices) DESC, w.available_at DESC NULLS LAST,
                        o.retrieved_at DESC NULLS LAST, w.slice_id) AS rank
            FROM {table("bronze.weather_raster_slice")} w
            JOIN {table("meta.source_objects")} o ON w.object_id=o.object_id
            WHERE w.source_id='era5_land' AND w.source_product='reanalysis-era5-land'
              AND w.variable IN {in_list(VARIABLES)}
              AND w.spatial_scope_id LIKE 'sonla-l12-h1-%'
              AND w.quality_status IN ('passed','warning') AND o.status='available'
              AND w.valid_time >= from_iso8601_timestamp('{(WARMUP - HOUR).isoformat()}')
              AND w.valid_time < from_iso8601_timestamp('{AFTER_LAST.isoformat()}')
        )
        SELECT hour, variable, unit, cycle, grid, scope, revision, slice_id, object_id,
               json_format(CAST(indices AS JSON)) AS indices,
               json_format(CAST(cell_values AS JSON)) AS "values"
        FROM ranked WHERE rank=1 ORDER BY hour,variable
    """)
    if not rows:
        raise ValueError("No eligible ERA5-Land slices for the replay period")
    grids = {row["grid"] for row in rows}
    weight_rows = reader.query(f"""
        SELECT w.source_grid_version AS grid, w.basin_id, g.cell_index, w.weight_by_basin
        FROM {table("silver.grid_basin_weight")} w
        JOIN {table("silver.source_grid")} g ON
            w.source_id=g.source_id AND w.source_grid_version=g.source_grid_version
            AND w.source_grid_id=g.source_grid_id
        WHERE w.source_id='era5_land' AND w.basin_version={quote(version)}
            AND w.source_grid_version IN {in_list(grids)}
            AND w.geometry_processing_version='equal-area-overlay-v1'
        ORDER BY 1,2,3
    """)
    weights = defaultdict(list)
    for row in weight_rows:
        weights[(row["grid"], row["basin_id"])].append((row["cell_index"], row["weight_by_basin"]))
    missing = [basin for basin in basin_ids if not any((grid, basin) in weights for grid in grids)]
    if missing:
        raise ValueError(f"Missing compatible weather weights for {missing}")
    timeline = [WARMUP + step * HOUR for step in range((AFTER_LAST - WARMUP) // HOUR)]
    sources = sorted({row["object_id"] for row in rows})
    return timeline, basin_hours(rows, weights, timeline, basin_ids), sources


def read_facilities(reader, version):
    table = reader.table
    rows = reader.query(f"""
        SELECT d.facility_id, d.name, d.facility_type AS type, to_hex(d.geometry_wkb) AS wkb,
            json_format(CAST(coalesce(array_agg(DISTINCT b.basin_id ORDER BY b.basin_id)
                FILTER (WHERE b.basin_id IS NOT NULL), ARRAY[]) AS JSON)) AS basin_ids
        FROM {table("silver.dim_facility")} d
        LEFT JOIN {table("silver.facility_basin")} b ON d.facility_id=b.facility_id
            AND d.facility_version=b.facility_version AND b.basin_version={quote(version)}
        WHERE d.is_current AND d.crs='EPSG:4326'
        GROUP BY 1,2,3,4 ORDER BY 1
    """)
    return collection(
        [feature(geometry(row.pop("wkb")).representative_point(), row) for row in rows]
    )


def read_roads(reader, basin_version, linked):
    table = reader.table
    version = reader.query(f"""
        SELECT road_version, count(DISTINCT road_edge_id) AS n
        FROM {table("silver.road_basin")}
        WHERE basin_version={quote(basin_version)} AND basin_id IN {in_list(linked)}
        GROUP BY 1 ORDER BY n DESC,road_version DESC LIMIT 1
    """)[0]["road_version"]
    rows = reader.query(f"""
        WITH chosen AS (
            SELECT road_edge_id, array_agg(DISTINCT basin_id ORDER BY basin_id) AS basin_ids
            FROM {table("silver.road_basin")}
            WHERE basin_version={quote(basin_version)} AND road_version={quote(version)}
            GROUP BY 1 HAVING count_if(basin_id IN {in_list(linked)}) > 0
        ), tags AS (
            SELECT object_id, osm_id, tags_json FROM {table("bronze.osm_feature_raw")}
            WHERE osm_type='way'
        )
        SELECT r.road_edge_id AS id, r.from_node_id AS source, r.to_node_id AS target,
            r.length_m, r.highway_class, to_hex(r.geometry_wkb) AS wkb, r.oneway,
            json_format(CAST(c.basin_ids AS JSON)) AS basin_ids, r.source_object_id,
            json_extract_scalar(t.tags_json,'$.name') AS name,
            json_extract_scalar(t.tags_json,'$.ref') AS ref
        FROM {table("silver.dim_road_edge")} r JOIN chosen c ON r.road_edge_id=c.road_edge_id
        LEFT JOIN tags t ON r.source_object_id=t.object_id AND CAST(r.osm_way_id AS VARCHAR)=t.osm_id
        WHERE r.road_version={quote(version)} AND r.crs='EPSG:4326'
          AND (r.highway_class IS NULL OR r.highway_class NOT IN
              ('path','footway','steps','cycleway','bridleway','pedestrian','construction','proposed'))
          AND coalesce(json_extract_scalar(t.tags_json,'$.motorcar'),
                       json_extract_scalar(t.tags_json,'$.motor_vehicle'),
                       json_extract_scalar(t.tags_json,'$.vehicle'),
                       json_extract_scalar(t.tags_json,'$.access'),'')
              NOT IN ('no','private','destination','customers','delivery','agricultural','forestry')
        ORDER BY r.road_edge_id
    """)
    if not rows:
        raise ValueError("No routable roads in the event basin subset")
    lengths = defaultdict(float)
    per_basin = reader.query(f"""
        SELECT basin_id, sum(length_m) / 1000 AS km FROM (
            SELECT basin_id, road_edge_id, max(length_inside_m) AS length_m
            FROM {table("silver.road_basin")} WHERE basin_version={quote(basin_version)}
                AND road_version={quote(version)} GROUP BY 1,2
        ) GROUP BY basin_id
    """)
    lengths.update((row["basin_id"], row["km"]) for row in per_basin)
    sources = {row["source_object_id"] for row in rows}
    evidence = reader.query(f"""
        SELECT DISTINCT CAST(year(retrieved_at) AS VARCHAR) AS year
        FROM {table("meta.source_objects")} WHERE object_id IN {in_list(sources)} ORDER BY 1
    """)
    return rows, version, lengths, [row["year"] for row in evidence]


def road_bundle(rows):
    """Build endpoints and an offline routing graph from the pinned Silver snapshot."""
    edges = []
    nodes = {}
    for row in rows:
        line = geometry(row["wkb"], 0.00005)
        coordinates = list(line.coords)
        for node, location in ((row["source"], coordinates[0]), (row["target"], coordinates[-1])):
            nodes.setdefault(
                node,
                {
                    "id": node,
                    "lon": location[0],
                    "lat": location[1],
                    "label": row["name"] or row["ref"] or row["highway_class"] or "Nút đường",
                },
            )
        edges.append(
            {
                "id": row["id"],
                "source": row["source"],
                "target": row["target"],
                "length_m": row["length_m"],
                "geometry": mapping(line),
                "basin_ids": row["basin_ids"],
                "direction": "forward" if row["oneway"] else "both",
            }
        )
    router = RoadRouter(edges)
    origin, destination = router.default_pair
    candidates = [nodes[origin], nodes[destination]]
    major = {"primary", "secondary", "trunk", "tertiary"}
    taken = {origin, destination}
    for row in rows:
        if row["source"] not in taken and row["highway_class"] in major:
            point = nodes[row["source"]]
            if all(
                abs(point["lon"] - p["lon"]) + abs(point["lat"] - p["lat"]) > 0.045
                for p in candidates
            ):
                candidates.append(point)
                taken.add(row["source"])
        if len(candidates) >= 18:
            break
    return edges, {"origin": origin, "destination": destination, "points": candidates}


def build_bundle(reader):
    links, version = event_scope(reader)
    linked = {row["basin_id"] for row in links}
    basins = read_basins(reader, version, linked)
    event_places = sorted({row["place_text"] for row in links if row["place_text"]})
    admin_labels = read_admin_labels(reader, basins, event_places)
    basin_ids = {b["properties"]["basin_id"] for b in basins}
    timeline, by_basin, weather_objects = read_weather(reader, version, basin_ids)
    facilities = read_facilities(reader, version)
    roads, road_version, road_lengths, road_years = read_roads(reader, version, linked)
    road_edges, route = road_bundle(roads)
    assessments = {}
    for basin in basins:
        p = basin["properties"]
        key = p["basin_id"]
        p["road_length_km"] = road_lengths.get(key)
        p["facility_count"] = sum(
            key in item["properties"]["basin_ids"] for item in facilities["features"]
        )
        assessments[key] = assess_series(
            by_basin[key],
            p["cn"],
            excess_threshold=THRESHOLDS["excess_mm"],
            runoff_threshold=THRESHOLDS["runoff_mm"],
            dry_rain_mm=DRY_RAIN_MM,
            dry_hours=DRY_HOURS,
        )
    slots = [
        {
            "time": hour.isoformat(),
            "assessments": [assessments[key][i] for key in sorted(basin_ids)],
        }
        for i, hour in enumerate(timeline)
        if hour >= FIRST
    ]
    event_ids = sorted({(row["flood_event_id"], row["event_revision"]) for row in links})
    identity = {
        "algorithm": "era5-retrospective-cn-ii-v2",
        "snapshots": reader.snapshots,
        "events": event_ids,
        "from": FIRST.isoformat(),
        "to": AFTER_LAST.isoformat(),
        "warmup_start": WARMUP.isoformat(),
        "thresholds": THRESHOLDS,
        "dry_hours": DRY_HOURS,
        "dry_rain_mm": DRY_RAIN_MM,
        "road_version": road_version,
    }
    run_id = hashlib.sha256(json.dumps(identity, sort_keys=True).encode()).hexdigest()[:20]
    years = sorted(
        {
            str(b["properties"]["population_year"])
            for b in basins
            if b["properties"]["population_year"] is not None
        }
    )
    label = f"OSM thu nhận {', '.join(road_years) or 'không rõ năm'} · WorldPop {', '.join(years)}"
    return {
        "run_id": run_id,
        "title": "Đợt lũ Sơn La · 26–27/07/2025",
        "event_start": EVENT_START,
        "event_end": EVENT_END,
        "event_revisions": event_ids,
        "event_places": event_places,
        "source_label": "ERA5-Land · Tái dựng lịch sử",
        "infrastructure_label": label,
        "thresholds": THRESHOLDS,
        "window_hours": 3,
        "dry_hours": DRY_HOURS,
        "dry_rain_mm": DRY_RAIN_MM,
        "slot_step_minutes": 60,
        "warmup_start": WARMUP.isoformat(),
        "slots": slots,
        "basins": collection(basins),
        "admin_labels": admin_labels,
        "facilities": facilities,
        "route": route,
        "road_edges": road_edges,
        "road_version": road_version,
        "weather_object_ids": weather_objects,
        "snapshot_refs": {name: str(value) for name, value in reader.snapshots.items()},
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    args = parser.parse_args()
    output = build_bundle(SnapshotReader())
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(
        mode="w", encoding="utf-8", dir=args.output.parent, suffix=".tmp", delete=False
    ) as stream:
        temp = Path(stream.name)
        try:
            json.dump(output, stream, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
            stream.flush()
            temp.replace(args.output)
        finally:
            temp.unlink(missing_ok=True)
    print(
        f"{args.output}: {len(output['slots'])} slots, {len(output['basins']['features'])} basins, "
        f"{len(output['road_edges'])} edges"
    )


if __name__ == "__main__":
    main()
