"""Reconcile native catchment labels with the original 30 m DEM support only.

No direction-code interpolation, fine D8 graph, policy change or feature publish.
Uses pinned objects and the untouched original DEM from a conditioning review.
"""

import argparse
import json
from pathlib import Path

import numpy as np
import rasterio
from rasterio.features import geometry_mask
from rasterio.windows import from_bounds
from shapely import from_wkb
from shapely.geometry import mapping

from flashflood_data.pipelines.silver_static_features.native_support import (
    fine_support_budget,
    reference_reachability,
)
from flashflood_data.pipelines.silver_static_features.raster_inputs import _digest, _key
from flashflood_data.pipelines.silver_static_features.reference_flow import native_d8_graph
from flashflood_data.pipelines.silver_static_features.runtime import StaticFeatureRuntime
from flashflood_data.shared.geospatial.hydrosheds import open_direction_archive
from flashflood_data.shared.geospatial.zonal import geometry_in_dataset_crs
from flashflood_data.storage.atomic import atomic_target


def review(runtime, root):
    root = root.resolve()
    if not root.is_relative_to(runtime.settings.staging_root.resolve()):
        raise ValueError('native support review must use diagnostic staging')
    output = root / 'native-support-review.json'
    if output.exists():
        raise ValueError('preserve the existing native support report')
    original = json.loads((root / 'review.json').read_text())
    plan = json.loads(runtime.store.read(_key(original['plan_uri'], 'staging')))
    names = list(original['snapshots_before'])

    def snapshots():
        return {name: runtime.catalog.load_table(tuple(name.split('.'))).current_snapshot().snapshot_id for name in names}

    before = snapshots()
    results = []
    for basin in plan['basins']:
        work = root / basin['basin_id']
        report = json.loads((work / 'review.json').read_text())
        dem = work / 'basin-dem.tif'
        if _digest(dem) != report['source_dem_checksum']:
            raise ValueError('original metric DEM changed after conditioning review')
        oid = basin['native_direction_object_id']
        source = plan['objects'][oid]
        archive = runtime.settings.staging_root / 'hydrology_review' / 'dem-cache' / f'{oid}.zip'
        if archive.stat().st_size != source['size_bytes'] or _digest(archive) != source['checksum']:
            raise ValueError('cached native DIR does not match the pinned registered source')
        geometry = from_wkb(bytes.fromhex(basin['geometry_hex']))
        reference = report['native_reference']['validated_reference']
        points = ([item['point'] for item in reference['sinks']] if reference.get('kind') == 'endorheic'
                  else [reference['point']])
        with open_direction_archive(archive) as native, rasterio.open(dem) as metric:
            window = from_bounds(*geometry.buffer(.2).bounds, transform=native.transform).round_offsets().round_lengths()
            codes = native.read(1, window=window, boundless=True, fill_value=255)
            native_transform = native.window_transform(window)
            downstream, order, valid = native_d8_graph(codes)
            cells = []
            for point in points:
                r, c = rasterio.transform.rowcol(native_transform, *point)
                if not 0 <= r < codes.shape[0] or not 0 <= c < codes.shape[1]:
                    raise ValueError('native reference outside review window')
                cells.append(r * codes.shape[1] + c)
            reaches = reference_reachability(downstream, order, valid, cells)
            polygon = geometry_in_dataset_crs(geometry, 'EPSG:4326', metric.crs)
            inside = geometry_mask([mapping(polygon)], out_shape=(metric.height, metric.width),
                                   transform=metric.transform, invert=True)
            metric_valid = (metric.read_masks(1) > 0) & np.isfinite(metric.read(1))
            budget = fine_support_budget(reaches, valid, native_transform, native.crs,
                                         inside, metric_valid, metric.transform, metric.crs)
        results.append({'basin_id': basin['basin_id'], 'source_object_id': oid,
                        'source_checksum': source['checksum'], 'original_metric_dem_checksum': report['source_dem_checksum'],
                        'support_budget': budget})
    after = snapshots()
    assert before == after
    summary = {'method': 'native-reference-support-on-metric-grid-v1', 'plan_uri': original['plan_uri'],
               'results': results, 'snapshots_before': before, 'snapshots_after': after,
               'silver_published': False, 'production_approved': False}
    with atomic_target(output) as partial:
        partial.write_text(json.dumps(summary, sort_keys=True), encoding='utf-8')
    print(json.dumps(summary, sort_keys=True), flush=True)
    return summary


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--conditioning-root', type=Path, required=True)
    args = parser.parse_args()
    review(StaticFeatureRuntime(), args.conditioning_root)
