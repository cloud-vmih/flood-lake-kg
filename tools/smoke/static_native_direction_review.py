"""Compare pinned basin/river references with a diagnostic HydroSHEDS v1.1 DIR.

No Raw/Bronze registration, feature publication, endpoint mutation, or Tc model.
All routing stays on the categorical raster's native grid (no interpolation).
"""

import argparse
import json
from pathlib import Path
from zipfile import ZipFile

import rasterio
from pyiceberg.expressions import In
from pyproj import Transformer
from rasterio.features import geometry_mask
from rasterio.windows import from_bounds
from shapely import from_wkb
from shapely.geometry import mapping

from flashflood_data.pipelines.silver_static_features.raster_inputs import _digest, _key
from flashflood_data.pipelines.silver_static_features.reference_flow import (
    native_d8_graph,
    verify_terminal_endpoints,
)
from flashflood_data.pipelines.silver_static_features.routing_diagnostics import routing_budget
from flashflood_data.pipelines.silver_static_features.runtime import StaticFeatureRuntime
from flashflood_data.storage.atomic import atomic_target

SOURCE_URL = 'https://data.hydrosheds.org/file/hydrosheds-v1-dir/hyd_as_dir_15s.zip'


def review(runtime, *, plan_uri, archive, run_id):
    document = json.loads(runtime.store.read(_key(plan_uri, 'staging')))
    names = [item['table'] for item in document['snapshots']] + ['silver.basin_static_feature', 'silver.basin_feature_lineage']

    def snapshots():
        return {name: runtime.catalog.load_table(tuple(name.split('.'))).current_snapshot().snapshot_id for name in names}

    before = snapshots()
    object_ids = sorted({item['object_id'] for basin in document['basins']
                         for item in basin['extra_inputs'] if item['group'] == 'river'})
    snapshot = next(item['snapshot_id'] for item in document['snapshots'] if item['table'] == 'bronze.river_reach_raw')
    rows = runtime.catalog.load_table(('bronze', 'river_reach_raw')).scan(
        snapshot_id=snapshot, row_filter=In('object_id', object_ids),
    ).to_arrow().to_pylist()
    rivers = {}
    for row in rows:
        if row['quality_status'] not in {'passed', 'warning'}:
            continue
        identifier = str(int(json.loads(row['source_fields_json'])['HYRIV_ID']))
        if identifier in rivers:
            raise ValueError('ambiguous native review river revision')
        rivers[identifier] = row
    with ZipFile(archive) as bundle:
        members = [item for item in bundle.namelist() if item.lower().endswith('.tif')]
        if len(members) != 1:
            raise ValueError('native reference archive must contain one TIFF')
    results = []
    with rasterio.open(f'/vsizip/{archive.resolve()}/{members[0]}') as ds:
        if str(ds.crs) != 'EPSG:4326' or ds.nodata != 255 or any(abs(value - 15 / 3600) > 1e-12 for value in ds.res):
            raise ValueError('diagnostic reference must be HydroSHEDS 15s WGS84 DIR with nodata 255')
        grid = {'crs': str(ds.crs), 'resolution_degrees': list(ds.res), 'transform': list(ds.transform),
                'nodata': ds.nodata, 'member': members[0]}
        for basin in document['basins']:
            geometry = from_wkb(bytes.fromhex(basin['geometry_hex']))
            window = from_bounds(*geometry.buffer(.2).bounds, transform=ds.transform).round_offsets().round_lengths()
            codes = ds.read(1, window=window, boundless=True, fill_value=255)
            transform = ds.window_transform(window)
            inside = geometry_mask([mapping(geometry)], out_shape=codes.shape, transform=transform, invert=True)
            downstream, order, valid = native_d8_graph(codes)

            def cell(point, grid_transform=transform, shape=codes.shape):
                r, c = rasterio.transform.rowcol(grid_transform, *point)
                if not 0 <= r < shape[0] or not 0 <= c < shape[1]:
                    raise ValueError('reference point lies outside the diagnostic window')
                return int(r * shape[1] + c)

            reference = basin.get('outlet_reference') or {}
            verified, reference_cells = [], []
            for sink in reference.get('sinks', []):
                row = rivers[sink['reach_id']]
                line = from_wkb(row['geometry_wkb'])
                if line.geom_type != 'LineString' or line.is_empty:
                    raise ValueError('native endpoint review requires a LineString')
                project = Transformer.from_crs(row['crs'], 'EPSG:4326', always_xy=True).transform
                points = [project(*line.coords[0][:2]), project(*line.coords[-1][:2])]
                cells = [cell(point) for point in points]
                terminal = verify_terminal_endpoints(codes, downstream, cells)
                item = {'reach_id': sink['reach_id'], 'original_point': sink.get('point'),
                        'endpoint_points': points, 'endpoint_codes': [int(codes.ravel()[index]) for index in cells],
                        'native_direction_verified': terminal is not None}
                if terminal is not None:
                    item['native_verified_point'] = list(points[cells.index(terminal)])
                    reference_cells.append(terminal)
                verified.append(item)
            if reference.get('point') is not None:
                reference_cells.append(cell(reference['point']))
            budget = routing_budget(downstream, order, inside, valid, reference_cells)
            result = {'basin_id': basin['basin_id'], 'endpoint_verification': verified,
                      'native_routing_budget': budget,
                      'native_reference_pixel_fraction': budget['reference_cell_count'] / budget['total_basin_cell_count'],
                      'native_zero_terminal_cell_count': sum(p['basin_cell_count'] for p in budget['partitions']
                                                             if codes.ravel()[p['cell_index']] == 0),
                      'all_sink_endpoints_verified': bool(verified) and all(item['native_direction_verified'] for item in verified)}
            results.append(result)
            print(json.dumps(result, sort_keys=True), flush=True)
    after = snapshots()
    if before != after:
        raise RuntimeError('input or published Silver snapshot changed during native direction review')
    summary = {'run_id': run_id, 'plan_uri': plan_uri, 'source_url': SOURCE_URL,
               'archive_checksum': _digest(archive), 'archive_size_bytes': archive.stat().st_size,
               'source_grid': grid, 'results': results, 'snapshots_before': before, 'snapshots_after': after,
               'source_registered_for_production': False, 'silver_published': False,
               'native_pixel_fraction_is_not_30m_area_coverage': True}
    root = runtime.settings.staging_root / 'hydrology_review' / 'native-direction-v1' / run_id
    root.mkdir(parents=True, exist_ok=True)
    with atomic_target(root / 'review.json') as partial:
        partial.write_text(json.dumps(summary, sort_keys=True), encoding='utf-8')
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--run-id', required=True)
    parser.add_argument('--plan-uri', required=True)
    parser.add_argument('--archive', required=True, type=Path)
    args = parser.parse_args()
    if Path(args.run_id).name != args.run_id or args.run_id in {'.', '..'}:
        parser.error('run-id must be one path component')
    review(StaticFeatureRuntime(), plan_uri=args.plan_uri, archive=args.archive, run_id=args.run_id)


if __name__ == '__main__':
    main()
