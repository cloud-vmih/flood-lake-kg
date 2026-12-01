"""Select a registered categorical direction source from pinned Bronze/Meta rows."""

from math import isclose

from shapely.geometry import box

from flashflood_data.shared.geospatial.hydrosheds import SOURCE_ID, SOURCE_VERSION


def select_native_direction(rasters, sources, geometry):
    candidates = [row for row in rasters if row['object_id'] in sources
                  and sources[row['object_id']]['source_id'] == SOURCE_ID
                  and box(*row['bbox_wgs84']).covers(geometry)]
    if len(candidates) != 1:
        raise ValueError('hydrology requires one unambiguous registered native DIR covering the basin')
    row = candidates[0]
    source = sources[row['object_id']]
    if (source['status'] != 'available' or source['source_version'] != SOURCE_VERSION or row['quality_status'] not in {'passed', 'warning'}
            or row['checksum'] != source['checksum'] or row['object_uri'] != source['object_uri']
            or row['property'] != 'flow_direction' or row['band_or_layer'] != 'band-1'
            or row['crs'] != 'EPSG:4326' or row['dtype'] != 'uint8' or row['nodata'] != 255
            or not all(isclose(row[key], 15 / 3600, rel_tol=0, abs_tol=1e-12)
                       for key in ('resolution_x', 'resolution_y'))):
        raise ValueError('native DIR inventory is inconsistent with its source contract')
    return row
