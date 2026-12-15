"""Overlay named geographic reference points onto pinned study basins for manual review."""

import argparse
import json
import re
from collections import defaultdict
from hashlib import sha256
from pathlib import Path

from pyproj import Transformer
from shapely import Point, from_wkb
from shapely.ops import transform


def _dms(value):
    degree, minute, second = value
    if not 0 <= minute < 60 or not 0 <= second < 60:
        raise ValueError("Coordinate minutes and seconds are outside their domain")
    magnitude = abs(degree) + minute / 60 + second / 3600
    return magnitude if degree >= 0 else -magnitude


def overlay_reference(reference, basin_shapes, event_candidates):
    if reference["coordinate_kind"] == "dms":
        x, y = _dms(reference["longitude"]), _dms(reference["latitude"])
    elif reference["coordinate_kind"] == "projected_xy":
        x, y = reference["east_m"], reference["north_m"]
    else:
        raise ValueError("Unsupported coordinate kind")
    to_wgs84 = Transformer.from_crs(reference["source_crs"], "EPSG:4326", always_xy=True)
    lon, lat = to_wgs84.transform(x, y, errcheck=True)
    point = Point(lon, lat)
    matches = sorted(basin_id for basin_id, geometry in basin_shapes.items() if geometry.covers(point))
    meters = Transformer.from_crs("EPSG:4326", "EPSG:32648", always_xy=True).transform
    boundary_distance = {
        basin_id: round(transform(meters, basin_shapes[basin_id].boundary).distance(transform(meters, point)))
        for basin_id in matches
    }
    return {
        **reference,
        "wgs84_lon_lat": [round(lon, 8), round(lat, 8)],
        "containing_basin_ids": matches,
        "linked_candidate_basin_ids": sorted(set(matches) & event_candidates),
        "distance_to_basin_boundary_m": boundary_distance,
        "flood_label_status": "unverified",
    }


def run(document, query, server):
    basin_snapshot = document["basin_snapshot_id"]
    links_snapshot = document["event_basin_snapshot_id"]
    version = document["basin_version"]
    if (
        any(type(pin) is not int or pin <= 0 for pin in (basin_snapshot, links_snapshot))
        or not re.fullmatch(r"basin-[0-9a-f]+", version)
    ):
        raise ValueError("Invalid Iceberg pins or basin version")
    basin_result = query(server, f"""
        SELECT basin_id, crs, to_hex(geometry_wkb) AS geometry_hex
        FROM lakehouse.silver.dim_basin FOR VERSION AS OF {basin_snapshot}
        WHERE basin_version = '{version}' AND hydrobasins_level = 12
    """)
    shapes = {}
    for row in basin_result["rows"]:
        if row["crs"] not in {"EPSG:4326", "OGC:CRS84"} or row["basin_id"] in shapes:
            raise ValueError("Unexpected CRS or duplicate basin in pinned topology")
        shapes[row["basin_id"]] = from_wkb(bytes.fromhex(row["geometry_hex"]))
    if not shapes:
        raise ValueError("Empty pinned basin topology")
    links_result = query(server, f"""
        SELECT flood_event_id, event_revision, basin_id
        FROM lakehouse.silver.event_basin FOR VERSION AS OF {links_snapshot}
        WHERE basin_version = '{version}' AND quality_status = 'passed'
    """)
    links = defaultdict(set)
    for link in links_result["rows"]:
        links[link["flood_event_id"], link["event_revision"]].add(link["basin_id"])
    sites = []
    for site in document["sites"]:
        candidates = links[site["flood_event_id"], site["event_revision"]]
        if not candidates:
            raise ValueError(f"No pinned Silver links for {site['place']}")
        references = [overlay_reference(ref, shapes, candidates) for ref in site["references"]]
        shortlist = {
            basin for ref in references if ref["reference_role"] != "declared_crs_check"
            for basin in ref["linked_candidate_basin_ids"]
        }
        sites.append({
            **site, "references": references, "original_candidate_basin_ids": sorted(candidates),
            "shortlist_basin_ids": sorted(shortlist), "flood_label_status": "unverified",
        })
    return {
        **document, "sites": sites,
        "query_ids": {"basins": basin_result["query_id"], "event_basin": links_result["query_id"]},
    }


def main():
    from tools.smoke.flood_events_trino_review import query

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("references", type=Path)
    parser.add_argument("--trino-url", default="http://127.0.0.1:8083")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    source = args.references.read_bytes()
    output = run(json.loads(source), query, args.trino_url)
    output["references_sha256"] = sha256(source).hexdigest()
    args.output.write_text(json.dumps(output, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
