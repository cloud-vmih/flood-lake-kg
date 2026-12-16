"""Rebuild the dashboard's classified rasters from harmonized GeoTIFFs."""

import json

import geopandas as gpd
import shapely as sh
import numpy as np
import rasterio
from PIL import Image, ImageColor
from rasterio.warp import Resampling, reproject, transform_bounds

from build_geography import BOUNDS, ROOT

DEST = ROOT / "web/dashboard/public/themes"
ELEVATION = [
    (0, "Dưới 300", "#30746d"),
    (300, "300–600", "#74a673"),
    (600, "600–1.000", "#c1c576"),
    (1000, "1.000–1.500", "#e3b373"),
    (1500, "1.500–2.000", "#c17855"),
    (2000, "2.000–2.500", "#915064"),
    (2500, "≥ 2.500", "#f9edee"),
]
COVER = [
    (10, "Cây gỗ", "#267554"),
    (20, "Cây bụi", "#a7b550"),
    (30, "Đồng cỏ", "#d4db87"),
    (40, "Canh tác", "#efa94d"),
    (50, "Xây dựng", "#f06069"),
    (60, "Đất trống", "#c7b5a7"),
    (70, "Băng tuyết", "#fafafa"),
    (80, "Mặt nước", "#4099e0"),
    (90, "Đất ngập nước", "#53dcc3"),
    (95, "Rừng ngập mặn", "#195345"),
    (100, "Rêu", "#b998cb"),
]


def render(path, name, classes):
    west, south, east, north = transform_bounds(4326, 3857, *BOUNDS)
    width = 2400
    height = round(width * (north - south) / (east - west))
    dem = name == "elevation"
    values = np.zeros((height, width), dtype="float32" if dem else "uint8")
    with rasterio.open(path) as src:
        reproject(
            rasterio.band(src, 1),
            values,
            dst_crs=3857,
            dst_transform=rasterio.transform.from_bounds(west, south, east, north, width, height),
            src_nodata=0,
            dst_nodata=0,
            resampling=Resampling.average if dem else Resampling.nearest,
        )
    indices = np.zeros_like(values, dtype="uint8")
    palette = [0, 0, 0]
    for i, (code, _, color) in enumerate(classes, 1):
        indices[values >= code if dem else values == code] = i
        palette.extend(ImageColor.getrgb(color))
    indices[values == 0] = 0
    if not indices.any() or ((values != 0) & (indices == 0)).any():
        raise ValueError(f"Empty or unclassified raster {path}")
    image = Image.fromarray(indices)
    image.putpalette(palette)
    image.save(DEST / f"{name}.png", transparency=0, optimize=True)
    present = set(np.unique(indices))
    return [
        {"label": label, "color": color}
        for i, (_, label, color) in enumerate(classes, 1)
        if i in present
    ]


def local_roads():
    roads = gpd.read_parquet(
        ROOT / "dataset/harmonized/exposure/road_segment.geoparquet",
        columns=["geometry", "highway"],
    ).to_crs(4326)
    features = []
    for kind in ("tertiary", "unclassified", "residential", "service", "track"):
        lines = roads[roads.highway == kind].geometry.simplify(0.00009)
        merged = sh.line_merge(sh.MultiLineString(lines.tolist()))
        geometry = json.loads(sh.to_geojson(sh.set_precision(merged, 0.00001)))
        features.append({"type": "Feature", "geometry": geometry, "properties": {"highway": kind}})
    (DEST / "local-roads.geojson").write_text(
        json.dumps({"type": "FeatureCollection", "features": features}, separators=(",", ":"))
        + "\n"
    )


if __name__ == "__main__":
    DEST.mkdir(exist_ok=True, parents=True)
    local_roads()
    rasters = ROOT / "dataset/harmonized/rasters"
    manifest = {
        "bounds": BOUNDS,
        "elevation": render(rasters / "dem_glo30.tif", "elevation", ELEVATION),
        "landcover": render(rasters / "worldcover_2021.tif", "landcover", COVER),
    }
    (ROOT / "web/dashboard/src/features/basins/rasters.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
