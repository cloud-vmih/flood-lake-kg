from __future__ import annotations

from pathlib import Path

import geopandas as gpd
import pytest
from shapely.geometry import LineString, box

from flashflood_data.pipelines.static_landing.adapters.hydro_fields import BASINATLAS_RAW_FIELDS
from flashflood_data.pipelines.static_landing.adapters.hydro_subset import build_hydro_subset


def _write_aoi(tmp_path: Path) -> Path:
    from flashflood_data.pipelines.study_area.aoi import StudyAreas, write_study_areas

    path = tmp_path / "vietnam_hydrological_aoi.geoparquet"
    geometry = box(103.0, 20.0, 103.2, 20.2)
    write_study_areas(StudyAreas(*(geometry,) * 6), tmp_path)
    return path


def _write_basins(tmp_path: Path) -> Path:
    path = tmp_path / "hydrobasins.shp"
    gpd.GeoDataFrame(
        {
            "HYBAS_ID": [102, 101, 999],
            "NEXT_DOWN": [101, 0, 0],
            "PFAF_ID": ["12", "11", "99"],
        },
        geometry=[
            box(103.1, 20.0, 103.2, 20.1),
            box(103.0, 20.0, 103.1, 20.1),
            box(110.0, 20.0, 110.1, 20.1),
        ],
        crs="EPSG:4326",
    ).to_file(path)
    return path


def test_hydrobasins_subset_is_sorted_and_records_selection(tmp_path: Path) -> None:
    result = build_hydro_subset(
        "hydrobasins_v1c", _write_basins(tmp_path), _write_aoi(tmp_path), tmp_path / "out"
    )

    layer = gpd.read_file(result.path)
    assert layer.HYBAS_ID.tolist() == [101, 102]
    assert result.source_feature_count == 3
    assert result.selected_feature_count == 2
    assert result.selected_hybas_ids == (101, 102)
    assert result.selection_version == "vietnam-l12-h1-v2-coverage"
    assert len(result.aoi_checksum) == 64
    assert result.path.with_suffix(".dbf").read_bytes()[1:4] == bytes((80, 1, 1))


def test_basinatlas_uses_hydrobasins_ids_and_allowlisted_fields(tmp_path: Path) -> None:
    values = {
        field: [101, 102, 999] if field == "HYBAS_ID" else [1, 2, 3]
        for field in BASINATLAS_RAW_FIELDS
    }
    values["unapproved"] = ["drop", "drop", "drop"]
    source = tmp_path / "basinatlas.gpkg"
    gpd.GeoDataFrame(
        values,
        geometry=[
            box(103.0, 20.0, 103.1, 20.1),
            box(103.1, 20.0, 103.2, 20.1),
            box(110.0, 20.0, 110.1, 20.1),
        ],
        crs="EPSG:4326",
    ).to_file(source, driver="GPKG")

    result = build_hydro_subset(
        "basinatlas_v10",
        source,
        _write_aoi(tmp_path),
        tmp_path / "out",
        selected_hybas_ids={101, 102},
    )

    layer = gpd.read_file(result.path)
    assert set(layer.HYBAS_ID) == {101, 102}
    assert set(layer.columns) == set(BASINATLAS_RAW_FIELDS) | {"geometry"}
    assert "unapproved" not in layer.columns


def test_basinatlas_selects_authoritative_ids_despite_geometry_differences(
    tmp_path: Path,
) -> None:
    values = {
        field: [101, 102] if field == "HYBAS_ID" else [1, 2] for field in BASINATLAS_RAW_FIELDS
    }
    source = tmp_path / "basinatlas.gpkg"
    gpd.GeoDataFrame(
        values,
        geometry=[
            box(103.0, 20.0, 103.1, 20.1),
            box(102.0, 19.0, 102.1, 19.1),
        ],
        crs="EPSG:4326",
    ).to_file(source, driver="GPKG")

    result = build_hydro_subset(
        "basinatlas_v10",
        source,
        _write_aoi(tmp_path),
        tmp_path / "out",
        selected_hybas_ids={101, 102},
    )

    assert set(gpd.read_file(result.path).HYBAS_ID) == {101, 102}


def test_hydrorivers_selects_intersections_without_clipping(tmp_path: Path) -> None:
    source = tmp_path / "rivers.gpkg"
    crossing = LineString([(102.9, 20.05), (103.3, 20.05)])
    outside = LineString([(110.0, 20.05), (110.2, 20.05)])
    gpd.GeoDataFrame({"HYRIV_ID": [7, 8]}, geometry=[crossing, outside], crs="EPSG:4326").to_file(
        source, driver="GPKG"
    )

    result = build_hydro_subset("hydrorivers_v10", source, _write_aoi(tmp_path), tmp_path / "out")

    layer = gpd.read_file(result.path)
    assert layer.HYRIV_ID.tolist() == [7]
    assert layer.geometry.iloc[0].equals(crossing)
    assert result.source_feature_count == 2
    assert result.selected_feature_count == 1


def test_subset_rejects_duplicate_feature_ids(tmp_path: Path) -> None:
    source = _write_basins(tmp_path)
    duplicate = gpd.read_file(source).iloc[[0, 0]].copy()
    duplicate.to_file(source)

    with pytest.raises(ValueError, match="duplicate HYBAS_ID"):
        build_hydro_subset("hydrobasins_v1c", source, _write_aoi(tmp_path), tmp_path / "out")


def test_missing_bundle_is_blocked_before_reading_source(tmp_path, monkeypatch):
    source = tmp_path / "large-source.shp"
    source.touch()
    aoi = tmp_path / "vietnam_hydrological_aoi.geoparquet"
    gpd.GeoDataFrame(geometry=[box(103, 20, 104, 21)], crs=4326).to_parquet(aoi)

    def unexpected_read(*args, **kwargs):
        raise AssertionError("large source must not be opened before AOI preflight")

    monkeypatch.setattr("pyogrio.read_info", unexpected_read)
    with pytest.raises(ValueError, match="manifest"):
        build_hydro_subset("hydrorivers_v10", source, aoi, tmp_path / "out")


def test_repaired_national_subset_keeps_required_local_reaches(tmp_path):
    from flashflood_data.core.config import StudyAreaConfig
    from flashflood_data.pipelines.study_area.aoi import build_study_areas, write_study_areas

    national = gpd.GeoDataFrame(
        {"HYBAS_ID": [1], "NEXT_DOWN": [0]}, geometry=[box(103, 20, 103.1, 20.1)], crs=4326
    )
    local = gpd.GeoDataFrame(
        {"HYBAS_ID": [2, 3], "NEXT_DOWN": [0, 2]},
        geometry=[box(103.2, 20, 103.3, 20.1), box(103.3, 20, 103.4, 20.1)],
        crs=4326,
    )
    areas = build_study_areas(
        box(103.21, 20.01, 103.22, 20.02),
        local,
        box(103, 20, 103.2, 20.1),
        national,
        StudyAreaConfig(),
    )
    aoi_dir = tmp_path / "aoi"
    write_study_areas(areas, aoi_dir, local_basin_ids=(2, 3), national_basin_ids=(1, 2, 3))
    reaches = [
        LineString([(103.21, 20.01), (103.29, 20.09)]),
        LineString([(103.31, 20.01), (103.5, 20.09)]),
    ]
    source = tmp_path / "rivers.gpkg"
    gpd.GeoDataFrame({"HYRIV_ID": [101, 102]}, geometry=reaches, crs=4326).to_file(source)
    result = build_hydro_subset(
        "hydrorivers_v10", source, aoi_dir / "vietnam_hydrological_aoi.geoparquet", tmp_path / "out"
    )
    rows = gpd.read_file(result.path)
    assert rows.HYRIV_ID.tolist() == [101, 102]
    assert rows.geometry.iloc[1].equals(reaches[1])
    assert result.required_local_feature_count == 2
    assert len(result.aoi_bundle_id) == 64


def test_mismatched_bundle_is_blocked_before_source_read(tmp_path, monkeypatch):
    aoi = _write_aoi(tmp_path)
    gpd.GeoDataFrame(geometry=[box(103, 20, 104, 21)], crs=4326).to_parquet(aoi)
    source = tmp_path / "large-source.shp"
    source.touch()
    monkeypatch.setattr("pyogrio.read_info", lambda *a, **kw: pytest.fail("source opened"))
    with pytest.raises(ValueError, match="checksum"):
        build_hydro_subset("hydrorivers_v10", source, aoi, tmp_path / "out")


def test_subset_rejects_bundle_published_while_reading_native_source(tmp_path, monkeypatch):
    import pyogrio

    from flashflood_data.pipelines.study_area.aoi import StudyAreas, write_study_areas

    aoi = _write_aoi(tmp_path)
    source = _write_basins(tmp_path)
    read_info = pyogrio.read_info
    switched = False

    def publish_during_read(path, *args, **kwargs):
        nonlocal switched
        if not switched:
            switched = True
            replacement = box(103, 20, 103.3, 20.3)
            write_study_areas(StudyAreas(*(replacement,) * 6), tmp_path)
        return read_info(path, *args, **kwargs)

    monkeypatch.setattr(pyogrio, "read_info", publish_during_read)
    with pytest.raises(ValueError, match="bundle.*changed"):
        build_hydro_subset("hydrobasins_v1c", source, aoi, tmp_path / "out")
