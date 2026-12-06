"""The single supported AOI build uses HydroBASINS L12."""

from pathlib import Path

import geopandas as gpd
from shapely.geometry import box
from typer.testing import CliRunner

from flashflood_data.catalog import AssetCatalog
from flashflood_data.cli import app
from flashflood_data.core.paths import ProjectPaths
from flashflood_data.pipelines.study_area import StudyAreaPipeline
from flashflood_data.pipelines.study_area.routing import load_routing_aoi


def test_lakehouse_aoi_reads_l12_without_l10(project_paths: ProjectPaths) -> None:
    root = project_paths.root
    config = root / "config"
    config.mkdir()
    (config / "study_area.yaml").write_text(
        "hydrobasins_level: 12\nupstream_hops: 1\n", encoding="utf-8"
    )
    basin_dir = project_paths.dataset / "hybas_as_lev01-12_v1c"
    basin_dir.mkdir()
    fixture = Path(__file__).parents[3] / "fixtures" / "hydro" / "basins_l10.geojson"
    gpd.read_file(fixture).to_file(basin_dir / "hybas_as_lev12_v1c.shp")
    aoi_dir = project_paths.harmonized / "aoi"
    admin_dir = project_paths.harmonized / "admin"
    aoi_dir.mkdir(parents=True)
    admin_dir.mkdir(parents=True)
    gpd.GeoDataFrame(geometry=[box(103.01, 20.01, 103.09, 20.09)], crs="EPSG:4326").to_parquet(
        aoi_dir / "core_aoi.geoparquet", index=False
    )
    gpd.GeoDataFrame(geometry=[box(103, 20, 103.15, 20.15)], crs="EPSG:4326").to_parquet(
        admin_dir / "vietnam_boundary.geoparquet", index=False
    )

    pipeline = StudyAreaPipeline(project_paths, AssetCatalog(project_paths), fetcher=object())
    summary = pipeline.run("fixture-aoi")

    assert summary.status == "completed"
    assert summary.selected_basins == 2
    assert summary.selected_vietnam_basins == 3
    assert (aoi_dir / "environmental_aoi.geoparquet").is_file()
    assert (aoi_dir / "hydrological_aoi.geoparquet").is_file()
    assert (aoi_dir / "vietnam_hydrological_aoi.geoparquet").is_file()
    assert not (aoi_dir / "routing_aoi_current").exists()
    original_aoi = {
        path.name: (path.read_bytes(), path.stat().st_ino, path.stat().st_mtime_ns)
        for path in aoi_dir.iterdir()
        if path.is_file()
    }
    basin_dir.rename(basin_dir.with_name("unavailable-hydrobasins"))

    result = CliRunner().invoke(app, ["build-routing-aoi", "--root", str(root)])

    assert result.exit_code == 0, result.output
    assert load_routing_aoi(aoi_dir).geometry.covers(box(103.01, 20.01, 103.09, 20.09))
    assert {
        name: (
            (aoi_dir / name).read_bytes(),
            (aoi_dir / name).stat().st_ino,
            (aoi_dir / name).stat().st_mtime_ns,
        )
        for name in original_aoi
    } == original_aoi


def test_make_has_only_l12_aoi_target() -> None:
    root = Path(__file__).parents[4]
    makefile = (root / "Makefile").read_text()
    assert "lakehouse-aoi:" in makefile
    assert "flashflood-data build-aoi --root ." in makefile
    assert "lakehouse-routing-aoi:" in makefile
    assert "flashflood-data build-routing-aoi --root ." in makefile
    assert "preflight-aoi:" not in makefile
    assert "--aoi-level" not in makefile
    assert "hydrobasins_level: 12" in (root / "config/study_area.yaml").read_text()
