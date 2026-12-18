"""Extract Sơn La's 2020 districts from the open geoBoundaries VNM ADM2 layer."""

import argparse
import json
from pathlib import Path

from shapely import make_valid, union_all
from shapely.geometry import mapping, shape

_NAMES = dict(zip(
    ("Bac Yen", "Mai Son", "Moc Chau", "Muong La", "Phu Yen", "Quynh Nhai",
     "Son La", "Song Ma", "Sop Cop", "Thuan Chau", "Van Ho", "Yen Chau"),
    ("Bắc Yên", "Mai Sơn", "Mộc Châu", "Mường La", "Phù Yên", "Quỳnh Nhai",
     "TP. Sơn La", "Sông Mã", "Sốp Cộp", "Thuận Châu", "Vân Hồ", "Yên Châu"),
    strict=True,
))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("adm2", type=Path)
    parser.add_argument("--public", type=Path, default=Path("web/dashboard/public/geography"))
    args = parser.parse_args()
    communes = json.loads((args.public / "communes.geojson").read_text())
    province = union_all([make_valid(shape(item["geometry"])) for item in communes["features"]])
    selected = {}
    for feature in json.loads(args.adm2.read_text())["features"]:
        name = feature["properties"]["shapeName"]
        if name not in _NAMES:
            continue
        polygon = make_valid(shape(feature["geometry"]))
        if polygon.intersection(province).area <= polygon.area * 0.5:
            continue
        if name in selected:
            raise ValueError(f"District repeated in Sơn La: {name}")
        point = polygon.representative_point()
        selected[name] = {
            "type": "Feature", "geometry": mapping(polygon),
            "properties": {"name": _NAMES[name], "label": [point.x, point.y], "year": 2020},
        }
    if set(selected) != set(_NAMES):
        raise ValueError(f"Missing districts: {sorted(set(_NAMES) - selected.keys())}")
    output = {"type": "FeatureCollection", "features": list(selected.values())}
    (args.public / "districts.geojson").write_text(json.dumps(output, ensure_ascii=False, separators=(",", ":")) + "\n")


if __name__ == "__main__":
    main()
