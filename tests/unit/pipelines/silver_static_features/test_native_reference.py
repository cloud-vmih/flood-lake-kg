"""Native source reference validation cannot approve or relabel 30 m hydrology."""

from copy import deepcopy
from zipfile import ZipFile

import numpy as np
import pytest
import rasterio
from rasterio.transform import from_origin
from shapely.geometry import box

from flashflood_data.pipelines.silver_static_features.native_inputs import select_native_direction
from flashflood_data.pipelines.silver_static_features.native_reference import (
    compute_native_reference,
)
from flashflood_data.shared.geospatial.hydrosheds import MEMBER, SOURCE_ID


def fixture(tmp_path):
    resolution = 15 / 3600
    transform = from_origin(104, 22, resolution, resolution)
    path = tmp_path / 'direction.tif'
    with rasterio.open(path, 'w', driver='GTiff', height=3, width=3, count=1, dtype='uint8',
                       crs='EPSG:4326', nodata=255, transform=transform) as ds:
        ds.write(np.array([[2, 4, 8], [1, 0, 16], [128, 64, 32]], dtype='uint8'), 1)
    archive = tmp_path / 'direction.zip'
    with ZipFile(archive, 'w') as bundle:
        bundle.write(path, MEMBER)
    geometry = box(104, 22 - 3 * resolution, 104 + 3 * resolution, 22)
    point = list(rasterio.transform.xy(transform, 1, 1))
    upstream = list(rasterio.transform.xy(transform, 0, 0))
    return archive, geometry, point, upstream


def test_registered_native_endpoint_can_be_resolved_without_changing_original_reference(tmp_path):
    archive, geometry, point, upstream = fixture(tmp_path)
    reference = {'kind': 'endorheic', 'sinks': [{'reach_id': '1', 'point': None, 'endpoint_candidates': [upstream, point]}]}
    report, artifact = compute_native_reference(archive, geometry, reference, tmp_path, source_object_id='registered')
    assert report['native_reference_status'] == 'passed'
    assert report['native_reference_pixel_fraction'] == 1
    assert report['routing_budget']['total_basin_cell_count'] == 9
    assert report['validated_reference']['sinks'][0]['point'] == point
    assert reference['sinks'][0]['point'] is None
    assert report['source_object_id'] == 'registered'
    assert report['is_30m_routing_coverage'] is False
    assert 'tc_hours' not in report
    assert artifact[1].is_file()


def test_wrong_native_sink_is_reported_as_rejected_not_repaired_to_a_better_pixel(tmp_path):
    archive, geometry, _, upstream = fixture(tmp_path)
    reference = {'kind': 'endorheic', 'sinks': [{'reach_id': '1', 'point': upstream}]}
    report, _ = compute_native_reference(archive, geometry, reference, tmp_path, source_object_id='registered')
    assert report['native_reference_status'] == 'rejected'
    assert 'terminal_reference_is_not_a_native_sink' in report['native_reference_reasons']
    assert report['validated_reference']['sinks'][0]['point'] == upstream


@pytest.mark.parametrize('damage', [None, 'checksum', 'uri', 'resolution', 'version', 'missing', 'duplicate'])
def test_inventory_selection_requires_one_compatible_registered_source(damage):
    source = {'object_id': 'dir', 'source_id': SOURCE_ID, 'source_version': '1.1', 'status': 'available',
              'checksum': 'sha', 'object_uri': 's3://raw/dir.zip'}
    row = {**source, 'quality_status': 'passed', 'bbox_wgs84': [103, 20, 105, 23],
           'property': 'flow_direction', 'band_or_layer': 'band-1', 'crs': 'EPSG:4326',
           'dtype': 'uint8', 'nodata': 255, 'resolution_x': 15 / 3600, 'resolution_y': 15 / 3600}
    rows = [row]
    if damage == 'checksum': row['checksum'] = 'other'
    elif damage == 'uri': row['object_uri'] = 's3://raw/other.zip'
    elif damage == 'resolution': row['resolution_x'] = 30 / 3600
    elif damage == 'version': source['source_version'] = '2'
    elif damage == 'missing': rows = []
    elif damage == 'duplicate': rows.append(deepcopy(row))
    if damage is None:
        assert select_native_direction(rows, {'dir': source}, box(104, 21, 104.1, 21.1)) == row
    else:
        with pytest.raises(ValueError):
            select_native_direction(rows, {'dir': source}, box(104, 21, 104.1, 21.1))
