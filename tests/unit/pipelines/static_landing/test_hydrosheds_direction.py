"""Native direction archives remain immutable categorical Raw, with strict pins."""

from pathlib import Path
from zipfile import ZipFile

import numpy as np
import pytest
import rasterio
from rasterio.transform import from_origin

from flashflood_data.catalog.models import SourceSpec
from flashflood_data.pipelines.static_bronze.parsers import parse_raster
from flashflood_data.pipelines.static_landing.adapters.hydrosheds import HydroShedsDirectionAdapter
from flashflood_data.shared.geospatial.hydrosheds import MEMBER, SOURCE_ID, open_direction_archive


def fixture(tmp_path, *, code=0, resolution=15 / 3600, nodata=255, member=MEMBER):
    path = tmp_path / 'direction.tif'
    with rasterio.open(path, 'w', driver='GTiff', height=3, width=3, count=1, dtype='uint8',
                       crs='EPSG:4326', nodata=nodata, transform=from_origin(104, 22, resolution, resolution)) as ds:
        ds.write(np.full((3, 3), code, dtype='uint8'), 1)
    archive = tmp_path / 'direction.zip'
    with ZipFile(archive, 'w') as bundle:
        bundle.write(path, member)
    adapter = HydroShedsDirectionAdapter(SourceSpec(source_id=SOURCE_ID, adapter='hydrosheds_direction',
                                                   version='1.1', license_id='HydroSHEDS-license-v1.1',
                                                   settings={'expected_checksum': 'a' * 64, 'expected_size': 123}))
    return archive, adapter


def test_resolution_and_publication_identity_are_explicit(tmp_path):
    archive, adapter = fixture(tmp_path)
    remote = adapter.resolve(None, [])[0]
    assert remote.expected_checksum == 'a' * 64
    assert remote.expected_size == 123
    assert remote.target_relative_path == Path('raw') / SOURCE_ID / 'hyd_as_dir_15s.zip'
    assert adapter.validate_raw(archive).passed
    with open_direction_archive(archive) as ds:
        assert ds.read(1).tolist() == [[0] * 3] * 3
        assert ds.read_masks(1).min() == 255  # Zero is a terminal, not NoData.


@pytest.mark.parametrize('kwargs', [{'code': 3}, {'resolution': 30 / 3600}, {'nodata': 0}, {'member': '../other.tif'}])
def test_wrong_codes_grid_nodata_and_raster_member_fail_validation(tmp_path, kwargs):
    archive, adapter = fixture(tmp_path, **kwargs)
    assert not adapter.validate_raw(archive).passed


def test_corrupt_zip_is_a_validation_failure(tmp_path):
    archive, adapter = fixture(tmp_path)
    archive.write_bytes(b'corrupt')
    assert not adapter.validate_raw(archive).passed


def test_bronze_keeps_native_header_and_raw_archive_identity(tmp_path):
    archive, _ = fixture(tmp_path, code=64)
    rows = parse_raster(archive, object_id='object', object_uri='s3://raw/dir.zip', checksum='checksum',
                        run_id='run', parser_version='hydrosheds-native-dir-v1', source_id=SOURCE_ID)
    assert len(rows) == 1
    row = rows[0]
    assert row['property'] == 'flow_direction'
    assert row['object_uri'] == 's3://raw/dir.zip' and row['checksum'] == 'checksum'
    assert row['resolution_x'] == pytest.approx(15 / 3600)
    assert row['dtype'] == 'uint8' and row['nodata'] == 255
    assert row['depth_interval'] is None
