from contextlib import contextmanager
from pathlib import Path

import numpy as np
import pytest
import rasterio
from pyproj import Transformer
from rasterio.transform import from_origin
from shapely.geometry import Polygon, box

from flashflood_data.pipelines.silver_curve_number.overlay import overlay_basin


def _raster(path: Path, data, transform, *, crs="EPSG:4326") -> Path:
    values = np.array(data, dtype="uint8")
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        count=1,
        dtype=values.dtype,
        nodata=0,
        width=values.shape[1],
        height=values.shape[0],
        transform=transform,
        crs=crs,
    ) as dataset:
        dataset.write(values, 1)
    return path


def _rectangle_area(bounds) -> float:
    west, south, east, north = bounds
    project = Transformer.from_crs(4326, 6933, always_xy=True)
    left, bottom = project.transform(west, south)
    right, top = project.transform(east, north)
    return (right - left) * (top - bottom)


def test_actual_pixel_intersection_includes_sliver_without_pixel_centers(tmp_path):
    soil = _raster(tmp_path / "soil.tif", [[11]], from_origin(104, 22, 2, 1))
    cover = _raster(tmp_path / "cover.tif", [[10, 40]], from_origin(104, 22, 1, 1))
    basin = box(104.8, 21.1, 105.4, 21.4)

    result = overlay_basin(basin, soil, [cover])

    assert result.basin_area_m2 == pytest.approx(_rectangle_area(basin.bounds))
    assert result.area_by_class_m2 == pytest.approx(
        {(10, 11): result.basin_area_m2 / 3, (40, 11): result.basin_area_m2 * 2 / 3}
    )


def test_adjacent_cover_tiles_use_native_soil_codes_and_leave_gaps_uncovered(tmp_path):
    soil = _raster(tmp_path / "soil.tif", [[2, 0, 3]], from_origin(104, 22, 1, 1))
    west = _raster(tmp_path / "west.tif", [[10, 255, 10, 10]], from_origin(104, 22, 0.5, 1))
    east = _raster(tmp_path / "east.tif", [[30, 0, 10, 10]], from_origin(106, 22, 0.5, 1))
    basin = box(104, 21, 108, 22)

    result = overlay_basin(basin, soil, [east, west])

    half_pixel = _rectangle_area((104, 21, 104.5, 22))
    assert result.basin_area_m2 == pytest.approx(8 * half_pixel)
    assert result.area_by_class_m2 == pytest.approx(
        {(10, 2): half_pixel, (255, 2): half_pixel, (30, 3): half_pixel}
    )


def test_area_weights_account_for_latitude_and_an_interior_hole(tmp_path):
    soil = _raster(tmp_path / "soil.tif", [[2]], from_origin(104, 62, 1, 2))
    cover = _raster(tmp_path / "cover.tif", [[10], [20]], from_origin(104, 62, 1, 1))
    outer = box(104, 60, 105, 62)
    hole = box(104.2, 60.1, 104.6, 60.4)
    basin = Polygon(outer.exterior.coords, [hole.exterior.coords])

    result = overlay_basin(basin, soil, [cover])

    assert result.area_by_class_m2 == pytest.approx(
        {
            (10, 2): _rectangle_area((104, 61, 105, 62)),
            (20, 2): _rectangle_area((104, 60, 105, 61)) - _rectangle_area(hole.bounds),
        }
    )
    assert sum(result.area_by_class_m2.values()) == pytest.approx(result.basin_area_m2)


def test_disjoint_basin_keeps_its_area_without_class_coverage(tmp_path):
    soil = _raster(tmp_path / "soil.tif", [[1]], from_origin(104, 22, 1, 1))
    cover = _raster(tmp_path / "cover.tif", [[10]], from_origin(104, 22, 1, 1))
    basin = box(104, 20, 105, 21)

    result = overlay_basin(basin, soil, [cover])

    assert result.basin_area_m2 == pytest.approx(_rectangle_area(basin.bounds))
    assert not result.area_by_class_m2


def test_diagonal_sliver_uses_projected_area(tmp_path):
    soil = _raster(tmp_path / "soil.tif", [[2]], from_origin(104, 22, 0.1, 0.1))
    cover = _raster(tmp_path / "cover.tif", [[10]], from_origin(104, 22, 0.1, 0.1))
    basin = Polygon([(104, 21.9), (104.018, 21.9), (104, 21.93)])

    result = overlay_basin(basin, soil, [cover])

    # EPSG:6933 area of the triangular section with its oblique side sampled at 1e-5°.
    assert result.area_by_class_m2[(10, 2)] == pytest.approx(3_089_156.78478, abs=0.01)


def test_overlay_reads_only_bounded_windows(tmp_path, monkeypatch):
    step = 1 / 12000
    soil = _raster(
        tmp_path / "soil.tif", np.full((2, 120), 2), from_origin(104, 22, 25 * step, 25 * step)
    )
    cover = _raster(
        tmp_path / "cover.tif", np.full((50, 3000), 10), from_origin(104, 22, step, step)
    )
    basin = box(104 + 900 * step, 22 - 35 * step, 104 + 2100 * step, 22 - 10 * step)
    reads = []
    open_raster = rasterio.open

    class Reader:
        def __init__(self, dataset):
            self.dataset = dataset

        def __getattr__(self, name):
            return getattr(self.dataset, name)

        def read(self, *args, window=None, **kwargs):
            reads.append((Path(self.dataset.name), window))
            return self.dataset.read(*args, window=window, **kwargs)

    @contextmanager
    def recorded_open(*args, **kwargs):
        with open_raster(*args, **kwargs) as dataset:
            yield Reader(dataset)

    monkeypatch.setattr(rasterio, "open", recorded_open)

    result = overlay_basin(basin, soil, [cover])

    assert result.area_by_class_m2 == pytest.approx({(10, 2): result.basin_area_m2})
    assert reads
    assert all(window is not None and window.width <= 1024 for _, window in reads)
    cover_windows = [window for path, window in reads if path == cover]
    assert min(window.col_off for window in cover_windows) >= 899
    assert max(window.col_off + window.width for window in cover_windows) <= 2101


def test_offset_soil_grid_splits_cover_pixels_and_clips_basin_edges(tmp_path):
    soil = _raster(tmp_path / "soil.tif", [[1, 2], [3, 0]], from_origin(104.5, 22.5, 1, 1))
    cover = _raster(tmp_path / "cover.tif", [[10, 40], [20, 30]], from_origin(104.75, 22.25, 1, 1))
    hole = box(105.2, 21.7, 105.3, 21.8)
    basin = box(104.6, 20.4, 106.6, 22.4).difference(hole)
    result = overlay_basin(basin, soil, [cover])

    expected = {
        (10, 1): _rectangle_area((104.75, 21.5, 105.5, 22.25)) - _rectangle_area(hole.bounds),
        (10, 2): _rectangle_area((105.5, 21.5, 105.75, 22.25)),
        (40, 2): _rectangle_area((105.75, 21.5, 106.5, 22.25)),
        (10, 3): _rectangle_area((104.75, 21.25, 105.5, 21.5)),
        (20, 3): _rectangle_area((104.75, 20.5, 105.5, 21.25)),
    }
    assert result.area_by_class_m2 == pytest.approx(expected)


def test_non_integer_scale_conserves_area(tmp_path):
    soil = _raster(tmp_path / "soil.tif", [[3, 4]], from_origin(104, 22, 1, 1))
    cover = _raster(tmp_path / "cover.tif", [[10] * 5], from_origin(104, 22, 0.4, 1))
    basin = box(104, 21, 106, 22)

    result = overlay_basin(basin, soil, [cover])

    assert result.area_by_class_m2 == pytest.approx(
        {(10, 3): result.basin_area_m2 / 2, (10, 4): result.basin_area_m2 / 2}
    )


def test_unsupported_crs_raises_before_overlay(tmp_path):
    soil = _raster(tmp_path / "soil.tif", [[1]], from_origin(104, 22, 1, 1))
    cover = _raster(tmp_path / "cover.tif", [[10, 10]], from_origin(104, 22, 0.5, 1), crs="EPSG:3857")

    with pytest.raises(ValueError, match="EPSG:4326"):
        overlay_basin(box(104, 21, 105, 22), soil, [cover])


def test_overlapping_worldcover_tiles_are_rejected(tmp_path):
    soil = _raster(tmp_path / "soil.tif", [[1]], from_origin(104, 22, 1, 1))
    first = _raster(tmp_path / "first.tif", [[10]], from_origin(104, 22, 1, 1))
    second = _raster(tmp_path / "second.tif", [[30]], from_origin(104, 22, 1, 1))

    with pytest.raises(ValueError, match="WorldCover tiles overlap"):
        overlay_basin(box(104, 21, 105, 22), soil, [first, second])


def test_water_tracks_missing_soil_without_counting_paired_water_twice(tmp_path):
    soil = _raster(tmp_path / "soil.tif", [[2, 0]], from_origin(104, 22, 1, 1))
    cover = _raster(
        tmp_path / "cover.tif",
        [[80, 80, 80, 10, 80, 0]],
        from_origin(104, 22, 0.5, 1),
    )
    basin = box(104.1, 21.2, 106.8, 21.8)

    result = overlay_basin(basin, soil, [cover])

    paired_water = _rectangle_area((104.1, 21.2, 105, 21.8))
    water_over_nodata = _rectangle_area((105, 21.2, 105.5, 21.8))
    water_outside_soil = _rectangle_area((106, 21.2, 106.5, 21.8))
    assert result.area_by_class_m2 == pytest.approx({
        (80, 2): paired_water,
        (80, None): water_over_nodata + water_outside_soil,
    })


def test_water_straddling_nodata_uses_only_the_missing_fraction(tmp_path):
    soil = _raster(tmp_path / "soil.tif", [[2, 0]], from_origin(104, 22, 1, 1))
    cover = _raster(tmp_path / "cover.tif", [[80]], from_origin(104.75, 22, 0.5, 1))
    basin = box(104.8, 21.4, 105.2, 21.8)
    result = overlay_basin(basin, soil, [cover])
    assert result.area_by_class_m2 == pytest.approx({
        (80, 2): _rectangle_area((104.8, 21.4, 105, 21.8)),
        (80, None): _rectangle_area((105, 21.4, 105.2, 21.8)),
    })
