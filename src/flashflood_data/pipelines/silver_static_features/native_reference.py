"""Registered native DIR reference checks, separate from 30 m feature routing."""

import json
from copy import deepcopy
from pathlib import Path

import rasterio
from rasterio.features import geometry_mask
from rasterio.windows import from_bounds
from shapely.geometry import mapping

from flashflood_data.pipelines.silver_static_features.reference_flow import (
    native_d8_graph,
    verify_terminal_endpoints,
)
from flashflood_data.pipelines.silver_static_features.routing_diagnostics import routing_budget
from flashflood_data.shared.geospatial.hydrosheds import open_direction_archive

METHOD = 'hydrosheds-native-d8-reference-v1'
ROLE = 'native_routing_reference_report'


def compute_native_reference(archive, geometry, reference, work, *, min_coverage=.99, source_object_id):
    """Validate references on their native grid; never substitute for 30 m coverage."""
    reference = deepcopy(reference or {})
    with open_direction_archive(archive) as ds:
        window = from_bounds(*geometry.buffer(.2).bounds, transform=ds.transform).round_offsets().round_lengths()
        codes = ds.read(1, window=window, boundless=True, fill_value=255)
        transform = ds.window_transform(window)
        inside = geometry_mask([mapping(geometry)], out_shape=codes.shape, transform=transform, invert=True)
        downstream, order, valid = native_d8_graph(codes)

        def cell(point):
            r, c = rasterio.transform.rowcol(transform, *point)
            if not 0 <= r < codes.shape[0] or not 0 <= c < codes.shape[1]:
                raise ValueError('native reference lies outside its review window')
            return int(r * codes.shape[1] + c)

        cells, reasons = [], []
        if reference.get('kind') == 'endorheic':
            for sink in reference.get('sinks', []):
                point = sink.get('point')
                if point is None:
                    endpoints = sink.get('endpoint_candidates', [])
                    indices = [cell(point) for point in endpoints]
                    verified = verify_terminal_endpoints(codes, downstream, indices)
                    if verified is not None:
                        point = endpoints[indices.index(verified)]
                        sink.update(point=point, selection_method='registered-native-dir-terminal-v1')
                if point is None:
                    reasons.append('unresolved_native_sink_reference')
                elif codes.ravel()[cell(point)] != 0:
                    reasons.append('terminal_reference_is_not_a_native_sink')
                else:
                    cells.append(cell(point))
        elif reference.get('point') is not None:
            outlet_cell = cell(reference['point'])
            if valid.ravel()[outlet_cell]:
                cells.append(outlet_cell)
            else:
                reasons.append('native_outlet_missing_data')
        else:
            reasons.append('missing_native_outlet_reference')
        if not cells:
            reasons.append('no_valid_native_reference_cell')
        budget = routing_budget(downstream, order, inside, valid, cells)
        fraction = budget['reference_cell_count'] / budget['total_basin_cell_count'] if budget['total_basin_cell_count'] else 0
        if fraction < min_coverage:
            reasons.append('native_reference_coverage_below_policy')
        for part in budget['partitions']:
            if part['is_reference'] and part['at_valid_data_edge']:
                reasons.append('native_reference_at_data_edge')
        report = {'method': METHOD, 'source_object_id': source_object_id,
                  'native_reference_status': 'passed' if not reasons else 'rejected',
                  'native_reference_reasons': sorted(set(reasons)), 'native_reference_pixel_fraction': fraction,
                  'native_grid': {'crs': str(ds.crs), 'resolution_degrees': list(ds.res),
                                  'window_transform': list(transform)},
                  'routing_budget': budget, 'validated_reference': reference,
                  'is_30m_routing_coverage': False}
    path = Path(work) / f'{ROLE}.json'
    path.write_text(json.dumps(report, sort_keys=True, allow_nan=False), encoding='utf-8')
    return report, (ROLE, path)
