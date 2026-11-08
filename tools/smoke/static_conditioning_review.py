"""Compare predeclared bounded stream-burn experiments, without Silver publication.

Reads pinned registered DEM, DIR and HydroRIVERS. Conditioned surfaces are local
staging artifacts only. Even a routing pass does not approve experimental Tc/Kb.
"""

import argparse
import json
from pathlib import Path

import numpy as np
import rasterio
from pyiceberg.expressions import In
from pyproj import Transformer
from rasterio.features import geometry_mask
from shapely import from_wkb, union_all
from shapely.geometry import box, mapping
from shapely.ops import transform

from flashflood_data.pipelines.silver_static_features.conditioning import condition_river_corridor
from flashflood_data.pipelines.silver_static_features.flow import compute_flow
from flashflood_data.pipelines.silver_static_features.native_reference import (
    compute_native_reference,
)
from flashflood_data.pipelines.silver_static_features.raster_inputs import (
    _digest,
    _key,
    compute_basin_terrain,
)
from flashflood_data.pipelines.silver_static_features.runtime import StaticFeatureRuntime
from flashflood_data.storage.atomic import atomic_target

DEPTHS = (0, 2, 5, 12)


def review(runtime, basin_ids, run_id):
    runtime.config = runtime.config.model_copy(update={'feature_groups': ('terrain', 'hydrology')})
    protected = [*runtime.config.input_tables.model_dump().values(), 'silver.basin_static_feature', 'silver.basin_feature_lineage']

    def snapshots():
        return {name: runtime.catalog.load_table(tuple(name.split('.'))).current_snapshot().snapshot_id for name in protected}

    before = snapshots()
    uri = runtime.plan(run_id, basin_ids)
    document = json.loads(runtime.store.read(_key(uri, 'staging')))
    root = runtime.settings.staging_root / 'hydrology_review' / 'conditioning-v1' / run_id
    if root.exists():
        raise ValueError('use a new run-id to preserve previous conditioning experiments')
    root.mkdir(parents=True)
    cache = runtime.settings.staging_root / 'hydrology_review' / 'dem-cache'
    cache.mkdir(exist_ok=True, parents=True)

    def raw_file(oid, suffix):
        source = document['objects'][oid]
        path = cache / f'{oid}{suffix}'
        if not path.exists() or path.stat().st_size != source['size_bytes'] or _digest(path) != source['checksum']:
            with atomic_target(path) as partial:
                runtime.store.download(_key(source['object_uri'], runtime.settings.raw_bucket), partial)
                if partial.stat().st_size != source['size_bytes'] or _digest(partial) != source['checksum']:
                    raise ValueError('conditioning review Raw checksum/size mismatch')
        return path

    river_ids = sorted({item['object_id'] for basin in document['basins'] for item in basin['extra_inputs'] if item['group'] == 'river'})
    river_snapshot = next(item['snapshot_id'] for item in document['snapshots'] if item['table'] == 'bronze.river_reach_raw')
    rivers = runtime.catalog.load_table(('bronze', 'river_reach_raw')).scan(
        snapshot_id=river_snapshot, row_filter=In('object_id', river_ids),
    ).to_arrow().to_pylist()
    rivers = [(row, from_wkb(row['geometry_wkb'])) for row in rivers
              if row['quality_status'] in {'passed', 'warning'} and row['geometry_wkb'] is not None]
    extracted, results = {}, []
    for basin in document['basins']:
        work = root / basin['basin_id']
        work.mkdir()
        compute_basin_terrain(
            basin, [raw_file(oid, '.dem') for oid in basin['dem_object_ids']], work,
            processing_crs=runtime.config.processing_crs, terrain_resolution_m=runtime.config.terrain_resolution_m,
            context_buffer_m=runtime.config.hydrology_context_buffer_m, extracted_tiles=extracted,
        )
        original = work / 'basin-dem.tif'
        checksum = _digest(original)
        geometry = from_wkb(bytes.fromhex(basin['geometry_hex']))
        native, _ = compute_native_reference(raw_file(basin['native_direction_object_id'], '.zip'), geometry,
                                              basin.get('outlet_reference'), work,
                                              min_coverage=runtime.config.min_valid_coverage_fraction,
                                              source_object_id=basin['native_direction_object_id'])
        if native['native_reference_status'] != 'passed':
            raise ValueError(f"native reference not usable for conditioning review: {basin['basin_id']}")
        reference = native['validated_reference']
        endorheic = bool(basin.get('is_endorheic')) or reference.get('kind') == 'endorheic'
        with rasterio.open(original) as ds:
            footprint = box(*ds.bounds).buffer(500)
            candidates = []
            guide_rows = []
            projections = {}
            for row, line in rivers:
                # Spatial selection is on the DEM context, never on a basin mask.
                if row['crs'] not in projections:
                    project = Transformer.from_crs(row['crs'], ds.crs, always_xy=True).transform
                    bounds_to_source = Transformer.from_crs(ds.crs, row['crs'], always_xy=True).transform
                    projections[row['crs']] = (project, transform(bounds_to_source, footprint))
                project, source_footprint = projections[row['crs']]
                if not line.intersects(source_footprint):
                    continue
                candidates.append(transform(project, line))
                guide_rows.append(row)
            guide = union_all(candidates)
            basin_metric = transform(Transformer.from_crs(4326, ds.crs, always_xy=True).transform, geometry)
            inside = geometry_mask([mapping(basin_metric)], out_shape=(ds.height, ds.width), transform=ds.transform, invert=True)
            raw = ds.read(1)
        report = {'basin_id': basin['basin_id'], 'basin_version': basin['basin_version'],
                  'source_dem_checksum': checksum, 'source_dem_object_ids': basin['dem_object_ids'],
                  'source_river_object_ids': sorted({row['object_id'] for row in guide_rows}),
                  'source_river_feature_ids': sorted(row['source_feature_id'] for row in guide_rows),
                  'native_source_object_id': basin['native_direction_object_id'],
                  'guide_feature_count': len(guide_rows), 'native_reference': native,
                  'cases': [], 'production_approved': False}
        for depth in DEPTHS:
            case_work = work / f'depth-{depth:02d}m'
            case_work.mkdir()
            conditioned = case_work / 'conditioned-dem.tif'
            modification = condition_river_corridor(original, conditioned, guide,
                                                     guide_crs=runtime.config.processing_crs,
                                                     max_lowering_m=depth, corridor_m=500)
            with rasterio.open(conditioned) as ds:
                corrected = ds.read(1)
            modification['modified_basin_cell_count'] = int((inside & np.isfinite(raw) & (raw != corrected)).sum())
            metrics, artifacts = compute_flow(
                conditioned, geometry, case_work, stream_threshold_cells=runtime.config.stream_threshold_cells,
                min_coverage=runtime.config.min_valid_coverage_fraction, outlet_hint=reference.get('point'),
                snap_tolerance_m=runtime.config.outlet_snap_tolerance_m, require_outlet_reference=True,
                basin_is_endorheic=endorheic, sink_references=reference.get('sinks'),
            )
            # Elevations in this experiment come from the modified surface. Never
            # publish its concentration-time estimates as physical feature values.
            for name in ('tc_hours', 'kb_fast_hours', 'kb_central_hours', 'kb_slow_hours'):
                metrics[name] = None
            case = {'max_lowering_m': depth, 'modification': modification, 'routing_metrics': metrics,
                    'metric_elevations_from_conditioned_surface': True, 'production_approved': False,
                    'conditioned_dem_checksum': _digest(conditioned),
                    'artifacts': [{'role': role, 'path': str(path), 'checksum': _digest(path)} for role, path in artifacts]}
            report['cases'].append(case)
            print(json.dumps({'basin_id': basin['basin_id'], 'depth_m': depth,
                              'coverage': metrics.get('hydrology_coverage_fraction'),
                              'kernel_status': metrics.get('hydrology_status'), 'production_approved': False}), flush=True)
        assert _digest(original) == checksum
        with atomic_target(work / 'review.json') as partial:
            partial.write_text(json.dumps(report, sort_keys=True, allow_nan=False), encoding='utf-8')
        results.append({'basin_id': basin['basin_id'], 'report_path': str(work / 'review.json'),
                        'coverage_by_depth': {str(case['max_lowering_m']): case['routing_metrics'].get('hydrology_coverage_fraction')
                                              for case in report['cases']}})
    after = snapshots()
    assert before == after
    summary = {'plan_uri': uri, 'predeclared_depths_m': list(DEPTHS), 'corridor_m': 500,
               'review_config': runtime.config.model_dump(mode='json'), 'results': results,
               'snapshots_before': before, 'snapshots_after': after, 'silver_published': False}
    with atomic_target(root / 'review.json') as partial:
        partial.write_text(json.dumps(summary, sort_keys=True), encoding='utf-8')
    print(json.dumps(summary, sort_keys=True), flush=True)
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--run-id', required=True)
    parser.add_argument('--basin-ids', nargs='+', default=['4120068000', '4120069620', '4121007960'])
    args = parser.parse_args()
    if Path(args.run_id).name != args.run_id or args.run_id in {'.', '..'}:
        parser.error('run-id must be one path component')
    review(StaticFeatureRuntime(), args.basin_ids, args.run_id)


if __name__ == '__main__':
    main()
