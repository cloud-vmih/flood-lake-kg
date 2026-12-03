import json
from pathlib import Path
from runpy import run_path

from shapely.geometry import Point, box

_labels = run_path(str(Path(__file__).resolve().parents[2] / "tools/replay_demo/labels.py"))
map_admin_labels = _labels["map_admin_labels"]


def test_admin_labels_use_real_names_and_anchor_within_visible_boundary():
    scope = box(103.5, 21.0, 104.0, 21.5)
    district = box(103.1, 21.1, 103.7, 21.4)
    commune = box(103.6, 21.2, 103.9, 21.49)
    rows = [
        {
            "id": "h",
            "source": "gadm_vnm_4_1",
            "fields": json.dumps({"NAME_2": "Sông Mã"}),
            "wkb": district.wkb_hex,
        },
        {
            "id": "x",
            "source": "sonla_admin_2025",
            "fields": json.dumps({"a03_ten": "Xã Chiềng Sơ"}),
            "wkb": commune.wkb_hex,
        },
        {
            "id": "outside",
            "source": "gadm_vnm_4_1",
            "fields": json.dumps({"NAME_2": "Ngoài vùng"}),
            "wkb": box(105, 22, 106, 23).wkb_hex,
        },
    ]
    labels = map_admin_labels(rows, scope, ["xã Chiềng Sơ"])

    assert {label["name"] for label in labels} == {"Sông Mã", "Xã Chiềng Sơ"}
    by_tier = {label["tier"]: label for label in labels}
    assert by_tier["commune"]["event_linked"]
    anchor = Point(*by_tier["district"]["coordinates"])
    assert district.contains(anchor) and scope.contains(anchor)
