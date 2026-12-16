"""Make a versionable, named GeoNames and OSM candidate catalog, never a verified register."""

import argparse
import csv
import hashlib
import io
import json
import zipfile
from pathlib import Path

import geopandas as gpd
import shapely

PLACES = {"PPL", "PPLL", "PPLA", "PPLA2", "PPLA3", "PPLA4"}


def build(vn, sites, boundary, output):
    province = shapely.union_all(gpd.read_parquet(boundary).to_crs(4326).geometry)
    shapely.prepare(province)
    features = []
    with zipfile.ZipFile(vn) as source, source.open("VN.txt") as stream:
        for row in csv.reader(
            io.TextIOWrapper(stream, encoding="utf-8"), delimiter="\t", quoting=csv.QUOTE_NONE
        ):
            if row[6] != "P" or row[7] not in PLACES or row[8] != "VN" or not row[1].strip():
                continue
            lon, lat = float(row[5]), float(row[4])
            if not shapely.intersects_xy(province, lon, lat):
                continue
            features.append(
                {
                    "type": "Feature",
                    "id": f"geonames/{row[0]}",
                    "geometry": {"type": "Point", "coordinates": [lon, lat]},
                    "properties": {
                        "point_type": "settlement",
                        "name": row[1].strip(),
                        "evidence": row[7],
                    },
                }
            )
    extra = json.loads(sites.read_text())
    # Building outlines alone do not establish a school, clinic or evacuation function.
    features.extend(
        f
        for f in extra["features"]
        if (f["properties"]["name"] or "").strip()
        and not f["properties"]["evidence"].startswith("building=")
    )
    document = {
        "type": "FeatureCollection",
        "features": sorted(features, key=lambda f: f["id"]),
        "sources": [
            {
                "provider": "GeoNames",
                "url": "https://download.geonames.org/export/dump/VN.zip",
                "license": "CC BY 4.0",
                "sha256": hashlib.sha256(vn.read_bytes()).hexdigest(),
            },
            {
                "provider": "© OpenStreetMap contributors via Geofabrik",
                "license": "ODbL 1.0",
                "url": "https://www.openstreetmap.org/copyright",
                "sha256": extra["pbf_sha256"],
            },
        ],
    }
    output.write_text(
        json.dumps(
            document, ensure_ascii=False, sort_keys=True, indent=None, separators=(",", ":")
        ).replace('},{"geometry":', '},\n{"geometry":')
        + "\n"
    )
    print(len(features), "catalog records")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("vn", type=Path)
    parser.add_argument("sites", type=Path)
    parser.add_argument(
        "--boundary", default="dataset/harmonized/admin/admin_commune_2025.geoparquet"
    )
    parser.add_argument(
        "--output", type=Path, default=Path("config/pipelines/silver/road_candidates.geojson")
    )
    args = parser.parse_args()
    build(args.vn, args.sites, args.boundary, args.output)
