"""Extract highway ways near a provincial boundary without applying ingestion filters."""

import argparse
import tempfile
from pathlib import Path

import geopandas as gpd
import osmium
from shapely.geometry import LineString


def extract(pbf, boundary, output):
    west, south, east, north = gpd.read_parquet(boundary).to_crs(4326).total_bounds
    records = []
    with tempfile.TemporaryDirectory(dir=output.parent) as tmp:
        processor = (
            osmium.FileProcessor(pbf)
            .with_locations(f"sparse_file_array,{tmp}/locations")
            .with_filter(osmium.filter.EntityFilter(osmium.osm.WAY))
            .with_filter(osmium.filter.KeyFilter("highway"))
        )
        for way in processor:
            if len(way.nodes) < 2 or way.tags.get("area") == "yes":
                continue
            coords = [(n.lon, n.lat) for n in way.nodes]
            x, y = zip(*coords)
            if max(x) < west or min(x) > east or max(y) < south or min(y) > north:
                continue
            records.append((way.id, way.tags["highway"], LineString(coords)))
    gpd.GeoDataFrame(
        records,
        columns=["osm_way_id", "highway", "geometry"],
        geometry="geometry",
        crs=4326,
    ).to_parquet(output)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("pbf", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument(
        "--boundary", default="dataset/harmonized/admin/admin_commune_2025.geoparquet"
    )
    args = parser.parse_args()
    extract(args.pbf, args.boundary, args.output)
