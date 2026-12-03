import json
from pathlib import Path
from types import SimpleNamespace
from zipfile import ZIP_DEFLATED, ZipFile

import geopandas as gpd
import httpx
import numpy as np
import pytest
import rasterio
from rasterio.transform import from_origin
from shapely.geometry import Polygon

from flashflood_data.catalog import AssetCatalog, sha256_file
from flashflood_data.core.config import EnvironmentSettings, StudyAreaConfig
from flashflood_data.core.paths import ProjectPaths
from flashflood_data.pipelines.static_bronze.parsers import parse_raster
from flashflood_data.pipelines.static_landing.acquisition import (
    SourcePreconditionError,
    acquire_validated_assets,
    prepare_source_objects,
)
from flashflood_data.pipelines.static_landing.adapters.base import SourceContext
from flashflood_data.pipelines.static_landing.adapters.registry import load_source_specs
from flashflood_data.pipelines.static_landing.config import load_static_landing_config
from flashflood_data.pipelines.static_landing.pipeline import StaticSourceLandingService
from flashflood_data.shared.storage_budget import StorageBudget
from flashflood_data.storage.http import DownloadFailed, HttpFetcher
from flashflood_data.storage.object_store import ObjectPublisher
from tests.unit.pipelines.static_landing.test_service import FakeInventory, MemoryObjectStore

ROOT = Path(__file__).resolve().parents[4]
RESOLUTION = 0.002083333  # Exact pixel size in the ORNL TIFF header.


@pytest.fixture
def hysogs_input(tmp_path):
    paths = ProjectPaths.discover(tmp_path)
    paths.ensure_output_dirs()
    aoi_path = paths.harmonized / "aoi" / "environmental_aoi.geoparquet"
    aoi_path.parent.mkdir()

    def xy(column, row):
        return 100 + column * RESOLUTION, 22 - row * RESOLUTION

    polygon = Polygon(
        [
            xy(*vertex)
            for vertex in [
                (1.1, 1.1),
                (1.1, 2.9),
                (1.9, 2.9),
                (1.9, 1.9),
                (3.9, 1.9),
                (3.9, 1.1),
            ]
        ]
    )
    gpd.GeoDataFrame(geometry=[polygon], crs="EPSG:4326").to_parquet(aoi_path)
    raster = tmp_path / "HYSOGs250m.tif"
    with rasterio.open(
        raster,
        "w",
        driver="GTiff",
        width=5,
        height=4,
        count=1,
        dtype="uint8",
        nodata=255,
        crs="EPSG:4326",
        transform=from_origin(100, 22, RESOLUTION, RESOLUTION),
    ) as dst:
        dst.write(
            np.array(
                [
                    [1, 1, 1, 1, 1],
                    [1, 11, 12, 13, 1],
                    [1, 14, 255, 4, 1],
                    [1, 1, 1, 1, 1],
                ],
                dtype="uint8",
            ),
            1,
        )
    package = tmp_path / "source.zip"
    with ZipFile(package, "w", ZIP_DEFLATED) as archive:
        archive.write(raster, "data/HYSOGs250m.tif")
    return paths, aoi_path, package


def source_setup(paths, token):
    spec = load_source_specs(ROOT / "config" / "sources")["hysogs250m"]
    raster = paths.root / "HYSOGs250m.tif"
    spec = spec.model_copy(
        update={
            "settings": {
                **spec.settings,
                "width": 5,
                "height": 4,
                "raster_size_bytes": raster.stat().st_size,
                "raster_sha256": sha256_file(raster),
            }
        }
    )
    policy = load_static_landing_config(ROOT / "config/pipelines/static_landing.yaml").source(
        "hysogs250m"
    )
    settings = EnvironmentSettings(_env_file=None, earthdata_token=token)
    context = SourceContext(paths, AssetCatalog(paths), StudyAreaConfig(), settings, "test-run")
    return policy, spec, context


def acquire(paths, policy, spec, context, transport, budget=None):
    with httpx.Client(transport=httpx.MockTransport(transport)) as client:
        fetcher = HttpFetcher(
            paths,
            context.catalog,
            budget or StorageBudget(paths.dataset, 2**30, 0),
            client=client,
            environment=context.environment,
        )
        return acquire_validated_assets(policy, spec, context, fetcher)


def no_network(_request):
    pytest.fail("unexpected Earthdata request")


def test_verified_cache_crop_preserves_native_cells_and_provenance(hysogs_input):
    paths, aoi, package = hysogs_input
    policy, spec, context = source_setup(paths, None)
    cache = paths.dataset / spec.settings["cache_relative_path"]
    cache.parent.mkdir(parents=True)
    cache.write_bytes(package.read_bytes())

    records = acquire(paths, policy, spec, context, no_network)
    staging = paths.dataset / "staging"
    (prepared,) = prepare_source_objects(
        policy,
        records,
        staging_root=staging,
        run_id=context.run_id,
        paths=paths,
        source_spec=spec,
    )

    assert prepared.path.suffix == ".tif"
    assert prepared.source_archive_checksum == sha256_file(package)
    assert prepared.selection["aoi_checksum"] == sha256_file(aoi)
    assert prepared.selection["aoi_version"]
    assert prepared.provider_metadata["doi"] == "10.3334/ORNLDAAC/1566"
    assert prepared.provider_metadata["hsg_codes"][14] == "D/D"
    with rasterio.open(prepared.path) as raster:
        assert raster.transform.almost_equals(
            from_origin(100 + RESOLUTION, 22 - RESOLUTION, RESOLUTION, RESOLUTION),
            precision=1e-10,
        )
        assert raster.crs.to_epsg() == 4326
        assert raster.dtypes == ("uint8",)
        assert raster.nodata == 255
        assert raster.read(1).tolist() == [[11, 12, 13], [14, 255, 255]]

    rows = parse_raster(
        prepared.path,
        source_id="hysogs250m",
        object_id="crop",
        object_uri="s3://raw/hysg.tif",
        checksum=sha256_file(prepared.path),
        run_id="bronze",
        parser_version="v1",
    )
    assert [(row["band_or_layer"], row["property"]) for row in rows] == [
        ("band-1", "hydrologic_soil_group")
    ]


def test_download_uses_bearer_and_reuses_validated_cache(hysogs_input, caplog):
    paths, _, package = hysogs_input
    token = "fixture-earthdata-secret"
    policy, spec, context = source_setup(paths, token)

    def transport(request):
        assert request.url.host == "data.ornldaac.earthdata.nasa.gov"
        assert request.url.path.endswith("/Global_Hydrologic_Soil_Group_1566.zip")
        assert request.headers["Authorization"] == f"Bearer {token}"
        return httpx.Response(
            200,
            headers={"Content-Type": "application/zip"},
            stream=httpx.ByteStream(package.read_bytes()),
        )

    (record,) = acquire(paths, policy, spec, context, transport)
    assert record.checksum == sha256_file(package)
    assert token not in json.dumps(record.model_dump(mode="json"))
    assert token not in caplog.text
    assert acquire(paths, policy, spec, context, no_network) == (record,)


def test_download_redirect_keeps_bearer_and_signed_url_out_of_logs(hysogs_input, caplog):
    paths, _, package = hysogs_input
    token = "fixture-earthdata-secret"
    signed_url = "https://files.example.invalid/data.zip?Signature=fixture-redirect-secret"
    policy, spec, context = source_setup(paths, token)
    caplog.set_level("INFO", logger="httpx")

    def transport(request):
        if request.url.host == "data.ornldaac.earthdata.nasa.gov":
            return httpx.Response(302, headers={"Location": signed_url})
        assert request.url == httpx.URL(signed_url)
        assert "Authorization" not in request.headers
        return httpx.Response(200, stream=httpx.ByteStream(package.read_bytes()))

    (record,) = acquire(paths, policy, spec, context, transport)

    assert record.source_uri == spec.settings["archive_url"]
    assert token not in caplog.text
    assert "fixture-redirect-secret" not in caplog.text


def test_hysogs_uses_its_bounded_storage_budget(hysogs_input, monkeypatch):
    paths, _, package = hysogs_input
    policy, spec, context = source_setup(paths, "fixture-token")
    monkeypatch.setattr(
        "flashflood_data.shared.storage_budget.shutil.disk_usage",
        lambda _: SimpleNamespace(free=5 * 2**30),
    )
    budget = StorageBudget(paths.dataset, 8 * 2**30, 10 * 2**30)

    (record,) = acquire(
        paths,
        policy,
        spec,
        context,
        lambda _: httpx.Response(200, stream=httpx.ByteStream(package.read_bytes())),
        budget=budget,
    )

    assert record.checksum == sha256_file(package)


def test_landing_publishes_and_reuses_only_the_crop_and_manifest(hysogs_input):
    paths, aoi, package = hysogs_input
    _, spec, context = source_setup(paths, None)
    cache = paths.dataset / spec.settings["cache_relative_path"]
    cache.parent.mkdir(parents=True)
    cache.write_bytes(package.read_bytes())
    store = MemoryObjectStore()
    config = load_static_landing_config(ROOT / "config/pipelines/static_landing.yaml")
    with httpx.Client(transport=httpx.MockTransport(no_network)) as client:
        service = StaticSourceLandingService(
            config=config,
            publisher=ObjectPublisher(store, "raw"),
            inventory=FakeInventory(),
            staging_root=paths.dataset / "staging",
            source_specs={spec.source_id: spec},
            paths=paths,
            catalog=context.catalog,
            fetcher=HttpFetcher(
                paths, context.catalog, StorageBudget(paths.dataset, 2**30, 0), client=client
            ),
            study_area=context.study_area,
            environment=context.environment,
        )
        first = service.publish_source(spec.source_id, "first-run")
        service.cleanup_batch(service.register_batch(first))
        rerun = service.publish_source(spec.source_id, "rerun")

    (object_,) = first.objects
    assert set(store.data) == {object_.object_key, object_.manifest_key}
    assert object_.object_key.endswith("/HYSOGs250m_environmental_aoi.tif")
    assert rerun.objects[0].reused
    assert rerun.rows[0].object_id == first.rows[0].object_id
    assert cache.is_file()
    manifest = json.loads(store.data[object_.manifest_key])
    assert manifest["source_uri"] == spec.settings["archive_url"]
    assert manifest["selection"]["aoi_checksum"] == sha256_file(aoi)
    assert manifest["source_archive_checksum"] == sha256_file(package)
    assert manifest["checksum"] == first.rows[0].checksum == store.sha256(object_.object_key)


def test_cache_with_an_unverified_raster_requires_a_remote_download(hysogs_input):
    paths, _, package = hysogs_input
    policy, spec, context = source_setup(paths, None)
    spec = spec.model_copy(update={"settings": {**spec.settings, "raster_sha256": "0" * 64}})
    cache = paths.dataset / spec.settings["cache_relative_path"]
    cache.parent.mkdir(parents=True)
    cache.write_bytes(package.read_bytes())

    with pytest.raises(DownloadFailed, match="FLASHFLOOD_EARTHDATA_TOKEN"):
        acquire(paths, policy, spec, context, no_network)


def test_missing_aoi_blocks_before_an_earthdata_request(hysogs_input):
    paths, aoi, _ = hysogs_input
    aoi.unlink()
    policy, spec, context = source_setup(paths, "fixture-token")

    with pytest.raises(SourcePreconditionError, match="environmental_aoi_missing"):
        acquire(paths, policy, spec, context, no_network)


def test_missing_token_blocks_before_an_earthdata_request(hysogs_input):
    paths, _, _ = hysogs_input
    policy, spec, context = source_setup(paths, None)

    with pytest.raises(DownloadFailed, match="FLASHFLOOD_EARTHDATA_TOKEN"):
        acquire(paths, policy, spec, context, no_network)


@pytest.mark.parametrize("status", [401, 403])
def test_earthdata_rejects_expired_token(hysogs_input, status):
    paths, _, _ = hysogs_input
    policy, spec, context = source_setup(paths, "expired-fixture-token")

    with pytest.raises(DownloadFailed, match="expired|rejected") as failure:
        acquire(paths, policy, spec, context, lambda _: httpx.Response(status))

    assert "expired-fixture-token" not in str(failure.value)


def test_verified_cache_can_be_added_after_authentication_failure(hysogs_input):
    paths, _, package = hysogs_input
    policy, spec, expired = source_setup(paths, "expired-fixture-token")
    with pytest.raises(DownloadFailed, match="credentials"):
        acquire(paths, policy, spec, expired, lambda _: httpx.Response(401))

    cache = paths.dataset / spec.settings["cache_relative_path"]
    cache.parent.mkdir(parents=True, exist_ok=True)
    cache.write_bytes(package.read_bytes())
    _, _, offline = source_setup(paths, None)

    (record,) = acquire(paths, policy, spec, offline, no_network)
    assert record.checksum == sha256_file(package)


def test_wrong_raster_download_leaves_next_run_free_to_download(hysogs_input):
    paths, _, package = hysogs_input
    policy, spec, context = source_setup(paths, "fixture-token")
    wrong_package = paths.root / "wrong-raster.zip"
    source_bytes = (paths.root / "HYSOGs250m.tif").read_bytes()
    with ZipFile(wrong_package, "w", ZIP_DEFLATED) as archive:
        archive.writestr("HYSOGs250m.tif", source_bytes[:-1] + bytes([source_bytes[-1] ^ 1]))

    with pytest.raises(DownloadFailed, match="valid HYSOGs ZIP"):
        acquire(
            paths,
            policy,
            spec,
            context,
            lambda _: httpx.Response(200, stream=httpx.ByteStream(wrong_package.read_bytes())),
        )

    assert not (paths.dataset / spec.settings["cache_relative_path"]).exists()
    (record,) = acquire(
        paths,
        policy,
        spec,
        context,
        lambda _: httpx.Response(200, stream=httpx.ByteStream(package.read_bytes())),
    )
    assert record.checksum == sha256_file(package)


def test_html_login_response_is_rejected_and_the_next_run_can_download(hysogs_input):
    paths, _, package = hysogs_input
    policy, spec, context = source_setup(paths, "fixture-token")

    def login_page(_request):
        return httpx.Response(
            200,
            headers={"Content-Type": "text/html"},
            stream=httpx.ByteStream(b"<html>Earthdata login</html>"),
        )

    with pytest.raises(DownloadFailed, match="ZIP"):
        acquire(paths, policy, spec, context, login_page)

    assert not (paths.dataset / spec.settings["cache_relative_path"]).exists()
    (record,) = acquire(
        paths,
        policy,
        spec,
        context,
        lambda _: httpx.Response(200, stream=httpx.ByteStream(package.read_bytes())),
    )
    assert record.checksum == sha256_file(package)
