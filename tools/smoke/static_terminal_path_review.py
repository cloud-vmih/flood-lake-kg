"""Trace terminal-river endpoints on existing 30 m diagnostic D8 artifacts.

Read-only for source rasters and lakehouse tables. This does not change routing
or infer that a river endpoint must match an exact DEM pixel.
"""
import argparse
import json
from pathlib import Path

import numpy as np
import rasterio
from pyproj import Transformer

from flashflood_data.pipelines.silver_static_features.raster_inputs import _digest
from flashflood_data.pipelines.silver_static_features.reference_flow import D8


def review(root):
    results = []
    for report in sorted(root.glob('[0-9]*/review.json')):
        document = json.loads(report.read_text())
        reference = document['native_reference']['validated_reference']
        if reference['kind'] != 'endorheic':
            continue
        original = report.parent / 'basin-dem.tif'
        if _digest(original) != document['source_dem_checksum']:
            raise ValueError('original DEM checksum mismatch')
        with rasterio.open(original) as dem:
            heights = dem.read(1)
            project = Transformer.from_crs(4326, dem.crs, always_xy=True)
            for case in document['cases']:
                work = report.parent / f"depth-{case['max_lowering_m']:02d}m"
                expected = next(a['checksum'] for a in case['artifacts'] if a['role'] == 'flow_direction')
                if _digest(work / 'flow_direction.tif') != expected:
                    raise ValueError('direction artifact checksum mismatch')
                with rasterio.open(work / 'flow_direction.tif') as ds:
                    if ds.transform != dem.transform or ds.crs != dem.crs or ds.shape != dem.shape:
                        raise ValueError('direction grid differs from original DEM')
                    codes = ds.read(1)
                for sink in reference['sinks']:
                    target = np.array(project.transform(*sink['point']))
                    for endpoint in sink.get('endpoint_candidates', []):
                        xy = project.transform(*endpoint)
                        r, c = dem.index(*xy)
                        seen, path = set(), []
                        reason = 'left_grid'
                        while 0 <= r < dem.height and 0 <= c < dem.width:
                            index = r * dem.width + c
                            if index in seen:
                                raise ValueError('cycle in diagnostic direction artifact')
                            seen.add(index)
                            code = int(codes[r, c])
                            if code not in (0, *D8):
                                reason = 'nodata'
                                break
                            path.append((r, c))
                            if code == 0:
                                reason = 'terminal'
                                break
                            dr, dc = D8[code]
                            r, c = r + dr, c + dc
                        if not path:
                            raise ValueError('endpoint outside valid direction window')
                        coords = np.array([dem.xy(r, c) for r, c in path])
                        elevation = np.array([heights[r, c] for r, c in path])
                        results.append({
                            'basin_id': document['basin_id'], 'reach_id': sink['reach_id'],
                            'depth_m': case['max_lowering_m'], 'endpoint_lonlat': endpoint,
                            'path_cell_count': len(path), 'termination': reason,
                            'distance_to_reference_at_end_m': float(np.linalg.norm(coords[-1] - target)),
                            'closest_distance_to_reference_m': float(np.linalg.norm(coords - target, axis=1).min()),
                            'path_length_m': float(np.linalg.norm(np.diff(coords, axis=0), axis=1).sum()),
                            'start_original_elevation_m': float(elevation[0]),
                            'end_original_elevation_m': float(elevation[-1]),
                            'original_surface_uphill_step_count': int((np.diff(elevation) > .01).sum()),
                            'interpretation': 'exact endpoint cell; no snapping; context path, not basin coverage',
                        })
    output = root / 'terminal-path-review.json'
    if output.exists():
        raise ValueError('preserve previous diagnostic output')
    output.write_text(json.dumps({'production_approved': False, 'results': results}, indent=2) + '\n')
    return results


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', type=Path, required=True)
    args = parser.parse_args()
    for row in review(args.root):
        print(json.dumps(row))
