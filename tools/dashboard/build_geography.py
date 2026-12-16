"""Generate static map context offline with the project's hydrology environment.

python tools/dashboard/build_geography.py --input dataset/harmonized
Requires Shapely >= 2.1 with GEOS >= 3.12 for shared edge simplification.
"""

import argparse
import json
from pathlib import Path

import geopandas as gpd
import numpy as np
import rasterio
import shapely as sh
from PIL import Image
from rasterio.warp import Resampling, reproject, transform_bounds
from scipy.ndimage import distance_transform_edt, gaussian_filter

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "web/dashboard/public/geography"
# MapLibre image sources interpolate linearly in projected Web Mercator.
BOUNDS = (102.962165, 20.313807, 105.229942, 22.540195)


def render_relief(path):
    west, south, east, north = transform_bounds(4326, 3857, *BOUNDS)
    width = 2400
    step = (east - west) / width
    height = round((north - south) / step)
    dem = np.zeros((height, width), dtype="float32")
    with rasterio.open(path) as src:
        if src.crs.to_epsg() != 4326 or not np.allclose(src.bounds, BOUNDS, rtol=0, atol=1e-6):
            raise ValueError("Check DEM bounds against the MapLibre image coordinates.")
        reproject(
            rasterio.band(src, 1),
            dem,
            dst_crs=3857,
            dst_transform=rasterio.transform.from_bounds(west, south, east, north, width, height),
            src_nodata=0,
            dst_nodata=0,
            resampling=Resampling.average,
        )

    # Shade long ridgelines as well as finer slopes, lit from the northwest.
    shade = np.zeros_like(dem)
    for radius, weight in [(0.7, 0.55), (4, 0.3), (14, 0.15)]:
        dy, dx = np.gradient(gaussian_filter(dem, radius), step)
        shade += weight * np.tanh((dx + dy) * 2.8)
    tone = np.clip(0.32 + dem / 5200 + shade * 0.52, 0, 1)
    # The source is clipped to an irregular study area with zero outside.
    fade = np.clip(distance_transform_edt(dem > 0) / 155, 0, 1).astype("float32")
    fade = fade * fade * (3 - 2 * fade)
    background = (11, 24, 39)
    rgb = np.empty((*dem.shape, 3), dtype="uint8")
    for channel, (low, high) in enumerate([(6, 51), (18, 83), (32, 103)]):
        rgb[:, :, channel] = background[channel] * (1 - fade) + fade * (low + tone * (high - low))
    Image.fromarray(rgb).save(OUT / "relief.webp", quality=90, method=5)


def feature(geom, **properties):
    geom = sh.orient_polygons(sh.set_precision(geom, 0.00001))
    if geom.is_empty or not geom.is_valid:
        raise ValueError(f"Invalid geometry for {properties}")
    return {"type": "Feature", "properties": properties, "geometry": sh.geometry.mapping(geom)}


def save(name, features):
    data = {"type": "FeatureCollection", "features": list(features)}
    (OUT / f"{name}.geojson").write_text(
        json.dumps(data, allow_nan=False, ensure_ascii=False, separators=(",", ":")) + "\n",
        encoding="utf-8",
    )


def locations(source):
    areas = gpd.read_parquet(source / "admin/admin_commune_2025.geoparquet").to_crs(4326)
    points = gpd.read_parquet(source / "exposure/settlement.geoparquet").to_crs(4326)
    points = points[points.name.notna() & (points.geom_type == "Point")]
    labels = []
    named_places = set()
    for row in areas.itertuples():
        code = row.current_commune_code
        for p in points[points.within(row.geometry)].itertuples():
            if p.place in {"city", "town"}:
                rank = 1 if p.name == "Sơn La" else 2
            else:
                rank = 3 if row.current_commune_name.split(" ", 1)[1] == p.name else 4
            named_places.add((code, p.name))
            labels.append(feature(p.geometry, name=p.name, code=code, rank=rank))

    # Retain only polygonal parts of repaired boundaries. Keep adjacent edges aligned.
    parts = areas.explode(index_parts=False)
    parts = parts[parts.geom_type == "Polygon"].copy()
    parts.geometry = sh.coverage_simplify(parts.geometry.values, 0.0008)
    communes = []
    for code, group in parts.groupby("current_commune_code"):
        name = group.current_commune_name.iloc[0]
        polygon = group.geometry.union_all()
        communes.append(feature(polygon, name=name, code=code))
        short = name.split(" ", 1)[1]
        if (code, short) not in named_places:
            # A town and a ward may share a name but occupy different locations.
            display = name if short in points.name.values else short
            point = polygon.representative_point()
            labels.append(feature(point, name=display, code=code, rank=3))
    save("communes", communes)
    save("places", sorted(labels, key=lambda f: f["properties"]["rank"]))


def networks(source):
    rivers = gpd.read_parquet(source / "hydro/river_reach.geoparquet").to_crs(4326)
    save(
        "rivers",
        (feature(row.geometry.simplify(0.0004), order=row.ORD_STRA) for row in rivers.itertuples()),
    )
    roads = gpd.read_parquet(
        source / "exposure/road_segment.geoparquet", columns=["geometry", "highway"]
    ).to_crs(4326)
    save(
        "roads",
        (
            feature(
                sh.MultiLineString(
                    roads[roads.highway == kind].geometry.simplify(0.00025).tolist()
                ),
                highway=kind,
            )
            for kind in ("trunk", "primary", "secondary")
        ),
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=ROOT / "dataset/harmonized")
    source = parser.parse_args().input
    OUT.mkdir(parents=True, exist_ok=True)
    render_relief(source / "rasters/dem_glo30.tif")
    networks(source)
    locations(source)
