"""Offline checks for the files shipped with the map, independent of the data lake."""

import json
from pathlib import Path

import pytest
from PIL import Image, ImageStat
from shapely.geometry import box, shape

ASSETS = Path(__file__).resolve().parents[2] / "web/dashboard/public/geography"
BOUNDS = box(102.962165, 20.313807, 105.229942, 22.540195)


def features(name):
    data = json.loads((ASSETS / f"{name}.geojson").read_text(encoding="utf-8"))
    assert data["type"] == "FeatureCollection"
    for f in data["features"]:
        geom = shape(f["geometry"])
        assert f["type"] == "Feature" and geom.is_valid and not geom.is_empty
        assert BOUNDS.covers(geom)
        yield f["properties"], geom


def test_locations():
    communes = {p["code"]: geom for p, geom in features("communes")}
    assert len(communes) == 75
    assert all(g.geom_type in {"MultiPolygon", "Polygon"} for g in communes.values())
    labels = list(features("places"))
    assert {p["code"] for p, _ in labels if p["rank"] <= 3} == communes.keys()
    for p, point in labels:
        assert p["name"].strip() and 1 <= p["rank"] <= 4
        assert point.geom_type == "Point" and communes[p["code"]].covers(point)
    (capital,) = [(p, g) for p, g in labels if p["rank"] == 1]
    assert capital[0]["name"] == "Sơn La"
    assert tuple(capital[1].coords[0]) == pytest.approx((103.91438, 21.32696), abs=0.00001)


def test_networks():
    rivers = list(features("rivers"))
    assert len(rivers) == 2081
    assert all(g.geom_type == "LineString" for _, g in rivers)
    assert {p["order"] for p, _ in rivers} == set(range(1, 7))
    roads = list(features("roads"))
    assert {p["highway"] for p, _ in roads} == {"trunk", "primary", "secondary"}
    assert all(g.geom_type == "MultiLineString" for _, g in roads)


def test_relief_and_size():
    with Image.open(ASSETS / "relief.webp") as image:
        assert image.height / image.width == pytest.approx(1.055, abs=0.002)
        assert ImageStat.Stat(image.convert("L")).stddev[0] > 6
    assert sum(p.stat().st_size for p in ASSETS.iterdir()) < 3_000_000


def test_classified_themes_are_registered_and_have_exact_legend_colors():
    from PIL import ImageColor
    manifest = json.loads((ASSETS.parents[1] / "src/features/basins/rasters.json").read_text())
    assert tuple(manifest["bounds"]) == BOUNDS.bounds
    for name in ("landcover", "elevation"):
        with Image.open(ASSETS.parent / f"themes/{name}.png") as image:
            assert image.height / image.width == pytest.approx(1.055, abs=0.002)
            assert image.info["transparency"] == 0
            colors = {color[:3] for _, color in image.convert("RGBA").getcolors() if color[3]}
            assert colors == {ImageColor.getrgb(item["color"]) for item in manifest[name]}
