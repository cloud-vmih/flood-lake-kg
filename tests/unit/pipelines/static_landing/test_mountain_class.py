from pathlib import Path

import httpx
import numpy as np
import pytest
import rasterio
from rasterio.transform import from_origin
from shapely.geometry import box

from flashflood_data.catalog import AssetCatalog, sha256_file
from flashflood_data.core.config import EnvironmentSettings, StudyAreaConfig
from flashflood_data.core.paths import ProjectPaths
from flashflood_data.pipelines.static_bronze.parsers import parse_raster
from flashflood_data.pipelines.static_landing.acquisition import (
    SourcePreconditionError,
    acquire_validated_assets,
    prepare_source_objects,
)
from flashflood_data.pipelines.static_landing.adapters import mountain_class
from flashflood_data.pipelines.static_landing.adapters.base import SourceContext
from flashflood_data.pipelines.static_landing.adapters.registry import load_source_specs
from flashflood_data.pipelines.static_landing.config import load_static_landing_config
from flashflood_data.pipelines.study_area.routing import write_routing_aoi
from flashflood_data.shared.storage_budget import StorageBudget
from flashflood_data.storage.http import HttpFetcher

ROOT = Path(__file__).resolve().parents[4]


def test_mountain_crop_keeps_native_classes_and_nodata_distinct_from_extent(tmp_path):
    paths = ProjectPaths.discover(tmp_path)
    paths.ensure_output_dirs()
    source_id = mountain_class.SOURCE_ID
    spec = load_source_specs(ROOT / "config/sources")[source_id]
    policy = load_static_landing_config(ROOT / "config/pipelines/static_landing.yaml").source(
        source_id
    )
    path = paths.dataset / spec.settings["staged_relative_path"]
    path.parent.mkdir(parents=True)
    with rasterio.open(
        path, "w", driver="GTiff", width=4, height=2, count=1, dtype="uint8",
        crs="EPSG:4326", nodata=255, transform=from_origin(104, 22, 0.1, 0.1),
    ) as raster:
        raster.write(np.array([[0, 7, 255, 3], [1, 6, 5, 2]], dtype="uint8"), 1)
    scope = write_routing_aoi(paths.harmonized / "aoi", box(103.99, 21.8, 104.29, 22))
    catalog = AssetCatalog(paths)
    context = SourceContext(paths, catalog, StudyAreaConfig(), EnvironmentSettings(_env_file=None),
                            "mountain-fixture")

    def reject_requests(request):
        pytest.fail(f"local mountain adoption made a network request to {request.url.host}")

    with httpx.Client(transport=httpx.MockTransport(reject_requests)) as client:
        fetcher = HttpFetcher(paths, catalog, StorageBudget(paths.dataset, 2**30, 0), client=client)
        checksum = sha256_file(path)
        sidecar = path.with_suffix(".tif.sha256")
        sidecar.write_text(f"{'0' * 64}  {path.name}\n")
        with pytest.raises(SourcePreconditionError, match="sha256_mismatch"):
            acquire_validated_assets(policy, spec, context, fetcher)
        sidecar.write_text(f"{checksum}  {path.name}\n")
        records = acquire_validated_assets(policy, spec, context, fetcher)
    prepared, = prepare_source_objects(
        policy,
        records,
        staging_root=tmp_path / "staging",
        run_id="prepare",
        paths=paths,
        source_spec=spec,
    )
    assert prepared.selection["routing_aoi_version"] == scope
    assert prepared.source_archive_checksum == checksum
    assert prepared.provider_metadata["class_codes"][0] == "outside_mountains"
    with rasterio.open(prepared.path) as raster:
        assert raster.bounds == (104.0, 21.8, 104.3, 22.0)
        cells = raster.read(1, masked=True)
        assert cells[0, :2].tolist() == [0, 7]
        assert cells.mask[0, 2]
        assert not raster.bounds.left <= 103.99 <= raster.bounds.right
        assert raster.transform == from_origin(104, 22, 0.1, 0.1)

    row, = parse_raster(
        prepared.path, source_id=source_id, object_id="object",
        object_uri="s3://raw/mountains.tif", checksum="a" * 64,
        run_id="parse", parser_version="mountain-class-v1",
    )
    assert row["property"] == "mountain_class"
    assert row["nodata"] == 255
