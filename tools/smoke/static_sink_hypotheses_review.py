"""Test every unresolved terminal endpoint as an explicit hypothesis, never approve it.

Reads pinned inputs and verified Raw DEM; writes only diagnostic staging. Even a
hypothesis with better coverage cannot become a production reference or Tc/Kb.
"""

import argparse
import itertools
import json
from hashlib import sha256
from pathlib import Path

from pyiceberg.expressions import In
from pyproj import Transformer
from shapely import from_wkb

from flashflood_data.pipelines.silver_static_features.flow import compute_flow
from flashflood_data.pipelines.silver_static_features.raster_inputs import (
    _digest,
    _key,
    compute_basin_terrain,
)
from flashflood_data.pipelines.silver_static_features.runtime import StaticFeatureRuntime
from flashflood_data.storage.atomic import atomic_target


def endpoint_hypotheses(reference, river_records, *, max_cases=16):
    """Enumerate possibilities independently of line coordinate order, not DEM fit."""
    records = {str(int(json.loads(row['source_fields_json'])['HYRIV_ID'])): row for row in river_records}
    choices = []
    for sink in reference.get('sinks', []):
        if sink.get('point') is not None:
            choices.append([sink])
            continue
        row = records[sink['reach_id']]
        geometry = from_wkb(row['geometry_wkb'])
        if geometry.geom_type != 'LineString' or geometry.is_empty:
            raise ValueError('terminal hypothesis requires a nonempty LineString')
        project = Transformer.from_crs(row['crs'], 'EPSG:4326', always_xy=True).transform
        endpoints = sorted({project(*geometry.coords[0][:2]), project(*geometry.coords[-1][:2])})
        choices.append([{**sink, 'point': list(point), 'selection_method': 'unvalidated-endpoint-hypothesis',
                         'is_hypothesis': True} for point in endpoints])
    count = 1
    for options in choices:
        count *= len(options)
    if count > max_cases:
        raise ValueError(f'terminal endpoint combinations exceed review limit {max_cases}')
    return [list(items) for items in itertools.product(*choices)] if choices else []


def review(runtime, basin_ids, run_id):
    runtime.config = runtime.config.model_copy(update={'feature_groups': ('terrain', 'hydrology')})
    inputs = list(runtime.config.input_tables.model_dump().values())
    names = [*inputs, 'silver.basin_static_feature', 'silver.basin_feature_lineage']

    def snapshots():
        return {name: runtime.catalog.load_table(tuple(name.split('.'))).current_snapshot().snapshot_id
                for name in names}

    before = snapshots()
    uri = runtime.plan(run_id, basin_ids)
    document = json.loads(runtime.store.read(_key(uri, 'staging')))
    root = runtime.settings.staging_root / 'hydrology_review' / 'endpoint-hypotheses-v1' / sha256(run_id.encode()).hexdigest()[:24]
    if (root / 'review.json').exists():
        raise ValueError('use a new run-id to preserve the existing diagnostic report')
    root.mkdir(parents=True, exist_ok=True)
    river_ids = sorted({item['object_id'] for basin in document['basins']
                        for item in basin['extra_inputs'] if item['group'] == 'river'})
    river_snapshot = next(item['snapshot_id'] for item in document['snapshots'] if item['table'] == 'bronze.river_reach_raw')
    rivers = runtime.catalog.load_table(('bronze', 'river_reach_raw')).scan(
        snapshot_id=river_snapshot, row_filter=In('object_id', river_ids),
    ).to_arrow().to_pylist()
    cache = runtime.settings.staging_root / 'hydrology_review' / 'dem-cache'
    cache.mkdir(exist_ok=True, parents=True)
    extracted = {}
    reports = []
    for basin in document['basins']:
        work = root / basin['basin_id']
        work.mkdir(exist_ok=True)
        paths = []
        for oid in basin['dem_object_ids']:
            source = document['objects'][oid]
            local = cache / f'{oid}.dem'
            if not local.exists() or local.stat().st_size != source['size_bytes'] or _digest(local) != source['checksum']:
                with atomic_target(local) as partial:
                    runtime.store.download(_key(source['object_uri'], runtime.settings.raw_bucket), partial)
                    if partial.stat().st_size != source['size_bytes'] or _digest(partial) != source['checksum']:
                        raise ValueError('hypothesis review Raw checksum/size mismatch')
            paths.append(local)
        compute_basin_terrain(
            basin, paths, work, processing_crs=runtime.config.processing_crs,
            terrain_resolution_m=runtime.config.terrain_resolution_m,
            context_buffer_m=runtime.config.hydrology_context_buffer_m, extracted_tiles=extracted,
        )
        reference = basin.get('outlet_reference') or {}
        endorheic = bool(basin.get('is_endorheic')) or reference.get('kind') == 'endorheic'
        cases = endpoint_hypotheses(reference, rivers) if endorheic else [None]
        report = {'basin_id': basin['basin_id'], 'reference': reference, 'cases': [],
                  'review_config': runtime.config.model_dump(mode='json'),
                  'input_snapshots': document['snapshots'], 'dem_object_ids': basin['dem_object_ids'],
                  'geometry_hash': sha256(bytes.fromhex(basin['geometry_hex'])).hexdigest()}
        for index, sinks in enumerate(cases):
            case_work = work / f'case-{index:02d}'
            case_work.mkdir(exist_ok=True)
            metrics, artifacts = compute_flow(
                work / 'basin-dem.tif', from_wkb(bytes.fromhex(basin['geometry_hex'])), case_work,
                stream_threshold_cells=runtime.config.stream_threshold_cells,
                min_coverage=runtime.config.min_valid_coverage_fraction,
                snap_tolerance_m=runtime.config.outlet_snap_tolerance_m,
                require_outlet_reference=True, outlet_hint=reference.get('point'),
                basin_is_endorheic=endorheic, sink_references=sinks,
            )
            case = {'case_id': index, 'sinks': sinks, 'metrics': metrics,
                    'reference_contains_hypotheses': any(item.get('is_hypothesis', False) for item in (sinks or [])),
                    'artifacts': [{'role': role, 'path': str(path), 'checksum': _digest(path)} for role, path in artifacts],
                    'production_approved': False}
            report['cases'].append(case)
            print(json.dumps({'basin_id': basin['basin_id'], 'case_id': index,
                              'coverage': metrics.get('hydrology_coverage_fraction'),
                              'hypothetical': case['reference_contains_hypotheses'],
                              'reasons': metrics.get('hydrology_reasons')}), flush=True)
        with atomic_target(work / 'report.json') as partial:
            partial.write_text(json.dumps(report, sort_keys=True, allow_nan=False), encoding='utf-8')
        reports.append({'basin_id': basin['basin_id'], 'case_count': len(cases),
                        'report_path': str(work / 'report.json'),
                        'coverage_by_case': [case['metrics'].get('hydrology_coverage_fraction') for case in report['cases']]})
    after = snapshots()
    if before != after:
        raise RuntimeError('input or Silver snapshot changed during hypothesis review')
    summary = {'plan_uri': uri, 'basins': reports, 'snapshots_before': before, 'snapshots_after': after,
               'review_config': runtime.config.model_dump(mode='json'),
               'silver_published': False, 'hypotheses_are_not_validated_references': True}
    with atomic_target(root / 'review.json') as partial:
        partial.write_text(json.dumps(summary, sort_keys=True), encoding='utf-8')
    print(json.dumps(summary, sort_keys=True), flush=True)
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--run-id', required=True)
    parser.add_argument('--context-buffer-m', type=float, default=1000)
    parser.add_argument('--basin-ids', nargs='+', default=['4120068000', '4120069620', '4121007960'])
    args = parser.parse_args()
    if Path(args.run_id).name != args.run_id or args.run_id in {'.', '..'}:
        parser.error('run-id must be one path component')
    runtime = StaticFeatureRuntime()
    runtime.config = type(runtime.config).model_validate({
        **runtime.config.model_dump(), 'hydrology_context_buffer_m': args.context_buffer_m,
    })
    review(runtime, args.basin_ids, args.run_id)


if __name__ == '__main__':
    main()
