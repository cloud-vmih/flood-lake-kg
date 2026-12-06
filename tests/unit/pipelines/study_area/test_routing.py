import shutil

import pytest
from shapely.geometry import LineString, Point, box

from flashflood_data.pipelines.study_area import routing


def test_routing_aoi_keeps_reviewed_detours_and_pins_previous_geometry(tmp_path):
    core = box(104.98, 20.98, 105.02, 21.02)
    vietnam = box(104, 20, 106, 22)
    detour = LineString([(104.99, 21), (104.99, 21.1), (105.01, 21.1), (105.01, 21)])
    destination = Point(105.1, 21.1)
    aoi = routing.build_routing_geometry(
        core, vietnam, buffer_km=1, additions=(detour, destination)
    )
    assert aoi.covers(detour)
    assert aoi.covers(destination)
    version = routing.write_routing_aoi(tmp_path, aoi)
    second = routing.write_routing_aoi(tmp_path, core)
    assert second != version
    assert routing.load_routing_aoi(tmp_path).version == second
    assert routing.load_routing_aoi(tmp_path, version=version).geometry.covers(detour)
    shutil.copyfile(
        tmp_path / "routing" / f"{second}.geoparquet",
        tmp_path / "routing" / f"{version}.geoparquet",
    )
    with pytest.raises(ValueError, match="geometry does not match"):
        routing.load_routing_aoi(tmp_path, version=version)
