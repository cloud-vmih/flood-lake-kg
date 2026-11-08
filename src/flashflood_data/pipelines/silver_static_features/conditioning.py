"""Bounded experimental river-corridor conditioning on an unchanged metric grid.

Only independent river geometry guides lowering. Basin polygons and selected
outlets are not inputs, so this operation cannot force a basin toward an outlet.
It is a sensitivity experiment, not an approved replacement for the terrain DEM.
"""

from pathlib import Path

import numpy as np
import rasterio
from pyproj import CRS
from rasterio.features import geometry_mask
from shapely import distance, points
from shapely.geometry import mapping

from flashflood_data.storage.atomic import atomic_target

METHOD = 'linear-tapered-river-burn-v1'


def condition_river_corridor(source: Path, destination: Path, guide, *, guide_crs,
                             max_lowering_m: float, corridor_m: float = 500, max_pixels=4_000_000):
    """Lower valid pixels by depth * max(0, 1-distance/corridor), in bounded chunks.

    Never raises terrain, fills NoData, overwrites an existing artifact, resamples
    the grid, or changes directions directly. Depth zero is the control case.
    """
    if (not np.isfinite(max_lowering_m) or max_lowering_m < 0
            or not np.isfinite(corridor_m) or corridor_m <= 0):
        raise ValueError('conditioning requires finite nonnegative depth and positive corridor width')
    if destination.exists() or destination.resolve() == source.resolve():
        raise FileExistsError('conditioning must write a new artifact, preserving the source')
    if guide.is_empty or guide.geom_type not in {'LineString', 'MultiLineString'} or not guide.is_valid:
        raise ValueError('conditioning requires valid independent river lines')
    with rasterio.open(source) as dem:
        crs = CRS.from_user_input(dem.crs)
        if (not crs.is_projected or any(axis.unit_conversion_factor != 1 for axis in crs.axis_info[:2])
                or crs != CRS.from_user_input(guide_crs)):
            raise ValueError('conditioning requires matching projected metre CRS for DEM and guide')
        if (dem.count != 1 or dem.transform.b or dem.transform.d or dem.transform.a <= 0
                or dem.transform.e >= 0 or not np.isclose(dem.res[0], dem.res[1])):
            raise ValueError('conditioning requires one north-up square DEM band')
        if dem.width * dem.height > max_pixels:
            raise ValueError('conditioning window exceeds memory limit')
        elevation = dem.read(1).astype('float64')
        valid = (dem.read_masks(1) > 0) & np.isfinite(elevation)
        corridor = geometry_mask([mapping(guide.buffer(corridor_m))], out_shape=elevation.shape,
                                 transform=dem.transform, invert=True) & valid
        lowering = np.zeros_like(elevation)
        rr, cc = np.where(corridor)
        if max_lowering_m:
            for start in range(0, len(rr), 65_536):
                rows, columns = rr[start:start + 65_536], cc[start:start + 65_536]
                xx, yy = rasterio.transform.xy(dem.transform, rows, columns)
                offsets = distance(points(np.asarray(xx), np.asarray(yy)), guide)
                lowering[rows, columns] = max_lowering_m * np.clip(1 - offsets / corridor_m, 0, 1)
        profile = dem.profile.copy()
        profile.update(dtype='float64', compress='deflate')
        with atomic_target(destination) as temporary, rasterio.open(temporary, 'w', **profile) as output:
            output.write(elevation - lowering, 1)
        modified = lowering > 0
        return {
            'method': METHOD, 'requested_max_lowering_m': float(max_lowering_m), 'corridor_m': float(corridor_m),
            'grid_crs': dem.crs.to_string(), 'grid_transform': list(dem.transform),
            'resolution_m': dem.res[0], 'valid_dem_cell_count': int(valid.sum()),
            'corridor_valid_cell_count': int(corridor.sum()), 'modified_cell_count': int(modified.sum()),
            'actual_max_lowering_m': float(lowering.max()),
            'mean_lowering_modified_m': float(lowering[modified].mean()) if modified.any() else 0,
            'integrated_lowering_m3': float(lowering.sum() * abs(dem.transform.a * dem.transform.e)),
            'nodata_preserved': True, 'source_overwritten': False, 'production_approved': False,
        }
