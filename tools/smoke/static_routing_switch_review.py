"""Locate 30 m routing switches from existing experiments; never publish features."""
import argparse
import json
from pathlib import Path

import numpy as np
import rasterio
from pyproj import Transformer
from rasterio.features import geometry_mask
from shapely import from_wkb
from shapely.geometry import mapping
from shapely.ops import transform

from flashflood_data.pipelines.silver_static_features.flow import basin_flow_metrics
from flashflood_data.pipelines.silver_static_features.raster_inputs import _digest
from flashflood_data.pipelines.silver_static_features.reference_flow import native_d8_graph


def roots(downstream, order, references):
    references = set(references)
    result = np.full(downstream.size, -1, dtype='int64')
    for index in reversed(order):
        target = downstream[index]
        result[index] = index if index in references or target < 0 else result[target]
    return result


def review(root, plan):
    geometry = {b['basin_id']: from_wkb(bytes.fromhex(b['geometry_hex'])) for b in plan['basins']}
    results = []
    for path in sorted(root.glob('[0-9]*/review.json')):
        report = json.loads(path.read_text())
        with rasterio.open(path.parent / 'basin-dem.tif') as ds:
            if _digest(Path(ds.name)) != report['source_dem_checksum']:
                raise ValueError('original DEM changed')
            elevation = ds.read(1)
            polygon = transform(Transformer.from_crs(4326, ds.crs, always_xy=True).transform, geometry[report['basin_id']])
            inside = geometry_mask([mapping(polygon)], out_shape=ds.shape, transform=ds.transform, invert=True)
            lonlat = Transformer.from_crs(ds.crs, 4326, always_xy=True)
            graphs = []
            for case in report['cases']:
                if case['max_lowering_m'] not in (0, 12):
                    continue
                artifact = next(a for a in case['artifacts'] if a['role'] == 'flow_direction')
                raster = path.parent / f"depth-{case['max_lowering_m']:02d}m" / 'flow_direction.tif'
                if _digest(raster) != artifact['checksum']:
                    raise ValueError('direction checksum mismatch')
                with rasterio.open(raster) as flow:
                    if flow.transform != ds.transform or flow.crs != ds.crs or flow.shape != ds.shape:
                        raise ValueError('grid mismatch')
                    raw = flow.read(1)
                    codes = np.where(flow.read_masks(1), raw, 255).astype('uint8')
                downstream, order, valid = native_d8_graph(codes)
                reference = [p['cell_index'] for p in case['routing_metrics']['routing_budget']['partitions'] if p['is_reference']]
                if not reference:
                    raise ValueError('reference missing from routing budget')
                terminals = roots(downstream, order, reference)
                supported = np.isin(terminals, reference)
                expected = case['routing_metrics']['routing_budget']['reference_cell_count']
                if int((supported & inside.ravel()).sum()) != expected:
                    raise ValueError('reference support differs from recorded basin budget')
                graphs.append((downstream, order, valid, terminals, supported))
            if len(graphs) != 2:
                raise ValueError('requires baseline and 12 m experiment')
            old, new = graphs
            contributions, _, _, _ = basin_flow_metrics(old[0], old[1], elevation, inside & old[2], ds.res[0])
            candidate = np.flatnonzero((old[0] != new[0]) & ~old[4] & new[4] & (contributions > 0))
            candidates = sorted(candidate, key=lambda i: (-int(contributions[i]), int(i)))
            chosen = []
            for index in candidates:
                r, c = divmod(int(index), ds.width)
                x, y = ds.xy(r, c)
                if any(np.hypot(x - item['x'], y - item['y']) < 300 for item in chosen):
                    continue
                targets = []
                for graph in graphs:
                    target = int(graph[0][index])
                    rr, cc = divmod(target, ds.width) if target >= 0 else (r, c)
                    targets.append({'row': rr, 'column': cc, 'original_elevation_m': float(elevation[rr, cc]),
                                    'root_cell': int(graph[3][index]), 'reaches_reference': bool(graph[4][index])})
                lon, lat = lonlat.transform(x, y)
                chosen.append({'x': x, 'y': y, 'lon': lon, 'lat': lat, 'row': r, 'column': c,
                               'inside_basin': bool(inside[r, c]), 'original_elevation_m': float(elevation[r, c]),
                               'baseline_upstream_basin_cells': int(contributions[index]),
                               'baseline': targets[0], 'burn_12m': targets[1]})
                if len(chosen) == 10:
                    break
            changed = inside.ravel() & (old[4] != new[4])
            results.append({'basin_id': report['basin_id'], 'basin_cells': int(inside.sum()),
                            'gained_reference_cells': int((changed & new[4]).sum()),
                            'lost_reference_cells': int((changed & old[4]).sum()),
                            'direction_switch_count': len(candidate), 'hotspots': chosen,
                            'hotspot_counts_overlap': True})
    output = root / 'routing-switch-review.json'
    if output.exists():
        raise ValueError('preserve existing report')
    output.write_text(json.dumps({'production_approved': False, 'results': results}, indent=2) + '\n')
    return results


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', type=Path, required=True)
    parser.add_argument('--plan', type=Path, required=True)
    args = parser.parse_args()
    for result in review(args.root, json.loads(args.plan.read_text())):
        print(json.dumps(result))
