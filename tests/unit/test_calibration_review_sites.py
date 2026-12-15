from pathlib import Path
from runpy import run_path

from shapely import box

module = run_path(
    str(Path(__file__).resolve().parents[2] / "tools/calibration/review_sites.py")
)


def test_geographic_reference_can_map_to_one_basin_without_becoming_a_flood_label():
    point = {
        "source_crs": "EPSG:4756",
        "coordinate_kind": "dms",
        "longitude": [103, 42, 3],
        "latitude": [21, 6, 50],
        "reference_role": "watercourse_endpoint",
    }
    result = module["overlay_reference"](
        point, {"4121027490": box(103.69, 21.10, 103.72, 21.13)}, {"4121027490"},
    )
    assert result["containing_basin_ids"] == ["4121027490"]
    assert result["linked_candidate_basin_ids"] == ["4121027490"]
    assert result["flood_label_status"] == "unverified"
