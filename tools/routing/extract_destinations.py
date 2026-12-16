"""Read additional OSM site candidates and road smoothness without building a national node index."""

import argparse
import hashlib
import json
from pathlib import Path

import geopandas as gpd
import osmium
import shapely
from shapely.geometry import LineString, Point, Polygon, mapping

GROUPS = {
    "healthcare": {"hospital", "clinic", "doctors", "health_post", "health_centre"},
    "education": {"school", "kindergarten", "college", "university"},
    "civic_support": {"community_centre", "townhall", "social_centre", "community_hall"},
    "shelter": {"shelter", "assembly_point", "emergency_assembly_point", "evacuation_centre"},
}


def classify(tags):
    if tags.get("access") in {"no", "private"}:
        return None
    for key in ("emergency", "social_facility", "healthcare", "amenity", "building"):
        value = tags.get(key)
        for kind, codes in GROUPS.items():
            if value in codes:
                return kind, f"{key}={value}"
    return None


def extract(pbf, boundary, output):
    area = shapely.union_all(gpd.read_parquet(boundary).to_crs(4326).geometry)
    shapely.prepare(area)
    features, ways, locations, smoothness = [], [], {}, {}

    def add(identity, tags, category, point):
        if not area.covers(point):
            return
        kind, evidence = category
        features.append(
            {
                "type": "Feature",
                "id": f"osm/{identity}",
                "geometry": mapping(point),
                "properties": {
                    "name": tags.get("name") or tags.get("name:vi"),
                    "point_type": "facility",
                    "facility_type": kind,
                    "evidence": evidence,
                },
            }
        )

    for way in osmium.FileProcessor(pbf, osmium.osm.WAY):
        if "highway" in way.tags and "smoothness" in way.tags:
            smoothness[way.id] = way.tags["smoothness"]
        category = classify(way.tags)
        if category and len(way.nodes) >= 2:
            refs = [n.ref for n in way.nodes]
            ways.append((way.id, refs, dict(way.tags), category))
            locations.update(dict.fromkeys(refs))
    for node in osmium.FileProcessor(pbf, osmium.osm.NODE):
        if node.id in locations:
            locations[node.id] = (node.location.lon, node.location.lat)
        if len(node.tags):
            category = classify(node.tags)
            if category:
                add(
                    f"node/{node.id}",
                    node.tags,
                    category,
                    Point(node.location.lon, node.location.lat),
                )
    for way_id, refs, tags, category in ways:
        points = [locations[n] for n in refs]
        if None in points:
            continue
        if refs[0] == refs[-1] and len(refs) >= 4:
            point = Polygon(points).representative_point()
        else:
            point = LineString(points).interpolate(0.5, normalized=True)
        add(f"way/{way_id}", tags, category, point)
    with pbf.open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
    output.write_text(
        json.dumps(
            {"pbf_sha256": digest, "features": features, "smoothness": smoothness},
            ensure_ascii=False,
        )
    )
    print("OSM site candidates", len(features))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("pbf", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument(
        "--boundary", default="dataset/harmonized/admin/admin_commune_2025.geoparquet"
    )
    args = parser.parse_args()
    extract(args.pbf, args.boundary, args.output)
