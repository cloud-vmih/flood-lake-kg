"""Strict native-grid HydroSHEDS v1.1 DIR archive contract."""

from pathlib import Path
from zipfile import ZipFile

import numpy as np
import rasterio

SOURCE_ID = 'hydrosheds_dir_15s_v11_as'
SOURCE_VERSION = '1.1'
SOURCE_URL = 'https://data.hydrosheds.org/file/hydrosheds-v1-dir/hyd_as_dir_15s.zip'
MEMBER = 'hyd_as_dir_15s.tif'
DIRECTION_CODES = (0, 1, 2, 4, 8, 16, 32, 64, 128, 255)


def open_direction_archive(path: Path):
    """Open only the declared raster without extracting or guessing ZIP members."""
    with ZipFile(path) as archive:
        names = [item.filename for item in archive.infolist()]
        if len(names) != len(set(names)) or [name for name in names if name.lower().endswith('.tif')] != [MEMBER]:
            raise ValueError('HydroSHEDS DIR archive must contain exactly the declared raster')
    dataset = rasterio.open(f'/vsizip/{path.resolve()}/{MEMBER}')
    if (str(dataset.crs) != 'EPSG:4326' or dataset.count != 1 or dataset.dtypes != ('uint8',)
            or dataset.nodata != 255 or dataset.transform.b or dataset.transform.d
            or dataset.transform.a <= 0 or dataset.transform.e >= 0
            or any(abs(value - 15 / 3600) > 1e-12 for value in dataset.res)):
        dataset.close()
        raise ValueError('HydroSHEDS DIR must be one north-up uint8 WGS84 15s band with nodata 255')
    return dataset


def validate_direction_archive(path: Path):
    """Validate categorical values blockwise, retaining the provider's native grid."""
    with open_direction_archive(path) as dataset:
        for _, window in dataset.block_windows(1):
            if not np.isin(dataset.read(1, window=window), DIRECTION_CODES).all():
                raise ValueError('HydroSHEDS DIR contains an unsupported direction code')
        return {'width': dataset.width, 'height': dataset.height, 'resolution_degrees': dataset.res[0]}
