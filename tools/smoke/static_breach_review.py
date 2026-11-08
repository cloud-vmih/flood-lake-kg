"""Controlled Whitebox depression-breach experiment on existing 30 m DEM copies.

No lakehouse client, table writes or production activation. Endorheic model and
experimental channel slopes remain unapproved even if routing coverage passes.
"""
import argparse
import json
import subprocess
from pathlib import Path

import numpy as np
import rasterio
from shapely import from_wkb

from flashflood_data.pipelines.silver_static_features.flow import compute_flow
from flashflood_data.pipelines.silver_static_features.raster_inputs import _digest


def review(root, plan, executable, method='hybrid'):
    output = root / f'breach-{method}-review-v1'
    output.mkdir(exist_ok=False)
    binary = {'sha256': _digest(executable), 'version': subprocess.check_output([str(executable), '--version'], text=True).strip()}
    geometry = {b['basin_id']: from_wkb(bytes.fromhex(b['geometry_hex'])) for b in plan['basins']}
    results = []
    for path in sorted(root.glob('[0-9]*/review.json')):
        document = json.loads(path.read_text())
        ref = document['native_reference']['validated_reference']
        for depth in (0, 12):
            case = next(c for c in document['cases'] if c['max_lowering_m'] == depth)
            original = path.parent / f'depth-{depth:02d}m' / 'conditioned-dem.tif'
            if _digest(original) != case['conditioned_dem_checksum']:
                raise ValueError('input checksum mismatch')
            work = output / document['basin_id'] / f'depth-{depth:02d}m'
            work.mkdir(parents=True)
            source, destination = work / 'input-dem.tif', work / 'breached-dem.tif'
            with rasterio.open(original) as ds:
                before = ds.read(1).astype('float64')
                valid = (ds.read_masks(1) > 0) & np.isfinite(before)
                if ds.res != (30., 30.):
                    raise ValueError('30 m required')
                profile = ds.profile.copy()
                profile.update(dtype='float64', nodata=-9999.)
                with rasterio.open(source, 'w', **profile) as target:
                    target.write(np.where(valid, before, -9999.), 1)
            options = (['-r=BreachDepressions', '--max_depth=12', '--max_length=17'] if method == 'hybrid'
                       else ['-r=BreachDepressionsLeastCost', '--dist=17', '--max_cost=12', '--fill=false'])
            command = [str(executable), *options, f'--dem={source.resolve()}', f'--output={destination.resolve()}']
            process = subprocess.run(command, capture_output=True, text=True, timeout=180, check=True)
            (work / 'whitebox.log').write_text(process.stdout + process.stderr)
            if not destination.exists():
                raise ValueError('Whitebox did not create output')
            with rasterio.open(destination) as ds:
                if ds.crs != profile['crs'] or ds.transform != profile['transform'] or ds.shape != before.shape:
                    raise ValueError('breach changed grid')
                after = ds.read(1)
                if not np.array_equal((ds.read_masks(1) > 0) & np.isfinite(after), valid):
                    raise ValueError('breach changed valid mask')
            delta = before[valid] - after[valid]
            metrics, artifacts = compute_flow(
                destination, geometry[document['basin_id']], work, min_coverage=.99,
                outlet_hint=ref.get('point'), snap_tolerance_m=500, require_outlet_reference=True,
                basin_is_endorheic=ref['kind'] == 'endorheic', sink_references=ref.get('sinks'),
            )
            for key in ('tc_hours', 'kb_fast_hours', 'kb_central_hours', 'kb_slow_hours'):
                metrics[key] = None
            row = {'basin_id': document['basin_id'], 'prior_river_burn_m': depth,
                   'source_checksum': case['conditioned_dem_checksum'],
                   'breached_checksum': _digest(destination), 'production_approved': False,
                   'command': command, 'max_lowering_from_experiment_input_m': float(delta.max()),
                   'max_raising_from_experiment_input_m': max(0., float(-delta.min())),
                   'lowered_cells': int((delta > 1e-6).sum()), 'raised_cells': int((delta < -1e-6).sum()),
                   'routing_metrics': metrics,
                   'artifacts': [{'role': role, 'sha256': _digest(p)} for role, p in artifacts]}
            if _digest(original) != case['conditioned_dem_checksum']:
                raise ValueError('input modified during experiment')
            (work / 'review.json').write_text(json.dumps(row, sort_keys=True, allow_nan=False))
            results.append(row)
            print(json.dumps({'basin_id': row['basin_id'], 'prior_burn_m': depth,
                              'coverage': metrics.get('hydrology_coverage_fraction'),
                              'lowered_cells': row['lowered_cells'], 'raised_cells': row['raised_cells']}), flush=True)
    (output / 'review.json').write_text(json.dumps({'binary': binary, 'production_approved': False,
                                                   'method': method, 'parameters': options,
                                                   'results': results}, sort_keys=True, allow_nan=False))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', type=Path, required=True)
    parser.add_argument('--plan', type=Path, required=True)
    parser.add_argument('--executable', type=Path, required=True)
    parser.add_argument('--method', choices=['hybrid', 'leastcost'], default='leastcost')
    args = parser.parse_args()
    review(args.root.resolve(), json.loads(args.plan.read_text()), args.executable.resolve(), args.method)
