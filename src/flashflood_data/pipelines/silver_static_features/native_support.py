"""Reconcile fine metric-grid support with an independently routed native graph.

This maps reachability labels, never direction codes, and does not manufacture
fine-resolution flow paths or concentration-time estimates.
"""

import numpy as np
from pyproj import CRS, Transformer


def reference_reachability(downstream, order, valid, reference_cells):
    references = set(reference_cells)
    if valid.size != downstream.size or any(not 0 <= i < valid.size or not valid.ravel()[i] for i in references):
        raise ValueError('native reachability requires valid reference cells and matching shapes')
    reaches = np.zeros(valid.size, dtype=bool)
    for index in reversed(order):
        target = downstream[index]
        reaches[index] = index in references or (target >= 0 and reaches[target])
    return reaches.reshape(valid.shape)


def fine_support_budget(reaches, native_valid, native_transform, native_crs,
                        inside, metric_valid, metric_transform, metric_crs):
    """Count metric basin pixels supported by native reference catchments.

    This is a support/area ledger for two source grids, not a fine-grid D8 solve.
    Missing DEM or native labels remain in the denominator and are not filled.
    """
    if (reaches.ndim != 2 or native_valid.shape != reaches.shape or inside.ndim != 2
            or metric_valid.shape != inside.shape):
        raise ValueError('fine support requires matching two-dimensional masks')
    if any(mask.dtype != bool for mask in (reaches, native_valid, inside, metric_valid)):
        raise ValueError('fine support accepts boolean labels, never raw categorical direction codes')
    crs = CRS.from_user_input(metric_crs)
    if (not crs.is_projected or any(axis.unit_conversion_factor != 1 for axis in crs.axis_info[:2])
            or metric_transform.b or metric_transform.d or metric_transform.a <= 0
            or metric_transform.e >= 0 or not np.isclose(metric_transform.a, -metric_transform.e)):
        raise ValueError('fine support requires a north-up square metre grid')
    project = Transformer.from_crs(crs, native_crs, always_xy=True)
    inverse = ~native_transform
    supported = other = native_missing = 0
    height, width = reaches.shape
    for start in range(0, inside.shape[0], 64):
        rr, cc = np.where(inside[start:start + 64] & metric_valid[start:start + 64])
        if not rr.size:
            continue
        rr = rr + start
        xx = metric_transform.c + (cc + .5) * metric_transform.a
        yy = metric_transform.f + (rr + .5) * metric_transform.e
        gx, gy = project.transform(xx, yy)
        columns, rows = inverse * (np.asarray(gx), np.asarray(gy))
        finite = np.isfinite(columns) & np.isfinite(rows)
        c = np.floor(np.where(finite, columns, 0)).astype('int64')
        r = np.floor(np.where(finite, rows, 0)).astype('int64')
        on_grid = finite & (c >= 0) & (c < width) & (r >= 0) & (r < height)
        valid_positions = np.flatnonzero(on_grid)
        valid_positions = valid_positions[native_valid[r[valid_positions], c[valid_positions]]]
        hits = int(reaches[r[valid_positions], c[valid_positions]].sum())
        supported += hits
        other += len(valid_positions) - hits
        native_missing += len(rr) - len(valid_positions)
    total = int(inside.sum())
    dem_missing = int((inside & ~metric_valid).sum())
    if supported + other + native_missing + dem_missing != total:
        raise ValueError('native/fine support ledger does not conserve basin pixels')
    pixel_area = float(abs(metric_transform.a * metric_transform.e))
    return {
        'total_metric_basin_cells': total, 'native_reference_supported_cells': supported,
        'other_native_catchment_cells': other, 'missing_native_cells': native_missing,
        'missing_dem_cells': dem_missing, 'conservation_passed': True,
        'native_reference_support_fraction': supported / total if total else None,
        'metric_pixel_area_m2': pixel_area, 'native_supported_metric_area_m2': supported * pixel_area,
        'metric_resolution_m': float(metric_transform.a),
        'is_fine_resolution_d8_routing': False, 'tc_approved': False,
    }
