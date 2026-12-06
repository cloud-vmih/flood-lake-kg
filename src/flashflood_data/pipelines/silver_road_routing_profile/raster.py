"""Candidate tile lookup and raster window reads using the River DEM opener."""

import math
import os
from contextlib import ExitStack
from functools import lru_cache
from itertools import pairwise
from urllib.parse import urlsplit

import numpy as np
import rasterio
from pyproj import Transformer
from rasterio.windows import Window

from flashflood_data.pipelines.silver_river.dem import _open_dem


class RasterSampler:
    def __init__(self, tiles, metric_crs, *, endpoint=None):
        self.tiles = tiles
        self.metric_crs = metric_crs
        self.to_wgs84 = Transformer.from_crs(metric_crs, "EPSG:4326", always_xy=True)
        self.endpoint = endpoint
        self._stack = ExitStack()
        self._open_readers = {}
        self._tile_support = {}
        self._read_cell = lru_cache(maxsize=16384)(self._read_cell_uncached)

    def __enter__(self):
        options = {"GDAL_CACHEMAX": 32 * 1024 * 1024, "GDAL_DISABLE_READDIR_ON_OPEN": "EMPTY_DIR"}
        if self.endpoint:
            parsed = urlsplit(self.endpoint)
            if parsed.scheme not in ("http", "https") or not parsed.netloc:
                raise ValueError("raster endpoint must be absolute HTTP(S)")
            options.update(
                AWS_S3_ENDPOINT=parsed.netloc,
                AWS_HTTPS="YES" if parsed.scheme == "https" else "NO",
                AWS_VIRTUAL_HOSTING="FALSE",
                AWS_REGION=os.environ.get("AWS_REGION", "us-east-1"),
            )
        self._stack.enter_context(rasterio.Env(**options))
        return self

    def __exit__(self, *exc):
        self._read_cell.cache_clear()
        self._open_readers.clear()
        self._tile_support.clear()
        return self._stack.__exit__(*exc)

    def for_metric_bounds(self, bounds):
        x0, y0, x1, y1 = self.to_wgs84.transform_bounds(*bounds)
        return tuple(
            tile
            for tile in self.tiles
            if x0 <= tile.bbox_wgs84[2]
            and x1 >= tile.bbox_wgs84[0]
            and y0 <= tile.bbox_wgs84[3]
            and y1 >= tile.bbox_wgs84[1]
        )

    def _reader(self, tile):
        if tile not in self._open_readers:
            dataset = _open_dem(tile, self.endpoint, self._stack)
            if dataset.crs is None or not 1 <= tile.band <= dataset.count:
                raise ValueError("raster tile must declare the expected CRS and band")
            transformer = Transformer.from_crs(self.metric_crs, dataset.crs, always_xy=True)
            self._open_readers[tile] = dataset, transformer, ~dataset.transform
        return self._open_readers[tile]

    def _read_cell_uncached(self, tile, row, column):
        dataset, _, _ = self._reader(tile)
        value = dataset.read(tile.band, window=Window(column, row, 1, 1), masked=True)[0, 0]
        if np.ma.is_masked(value):
            return None
        value = float(value) * dataset.scales[tile.band - 1] + dataset.offsets[tile.band - 1]
        return value if math.isfinite(value) else None

    def sample(self, x, y, *, candidates):
        values = []
        covered = False
        for tile in candidates:
            dataset, transformer, to_pixel = self._reader(tile)
            column, row = to_pixel * transformer.transform(x, y)
            if not (0 <= column < dataset.width and 0 <= row < dataset.height):
                continue
            covered = True
            value = self._read_cell(tile, math.floor(row), math.floor(column))
            if value is not None:
                values.append(value)
        if not values:
            return None, "nodata" if covered else "outside_coverage"
        if max(values) - min(values) > 1e-6:
            return None, "ambiguous_overlap"
        return values[0], "sampled"

    def support_m(self, bounds):
        """Conservatively bound pixel support by the largest candidate cell diagonal."""
        candidates = self.for_metric_bounds(bounds)
        for tile in candidates:
            if tile in self._tile_support:
                continue
            dataset, _, _ = self._reader(tile)
            to_metric = Transformer.from_crs(dataset.crs, self.metric_crs, always_xy=True)
            center_col, center_row = dataset.width / 2, dataset.height / 2
            corners = [
                to_metric.transform(*(dataset.transform * (center_col + dc, center_row + dr)))
                for dc, dr in [(0, 0), (1, 1), (0, 1), (1, 0)]
            ]
            self._tile_support[tile] = max(math.dist(*corners[:2]), math.dist(*corners[2:]))
        return max((self._tile_support[tile] for tile in candidates), default=0.0)

    def pixel_breaks(self, x0, y0, x1, y1, candidates):
        """Return segment parameters for candidate pixel edges in the native grid."""
        breaks = {0.0, 1.0}
        for tile in candidates:
            dataset, transformer, to_pixel = self._reader(tile)
            c0, r0 = to_pixel * transformer.transform(x0, y0)
            c1, r1 = to_pixel * transformer.transform(x1, y1)
            bounds = _clip_segment(c0, r0, c1, r1, dataset.width, dataset.height)
            if bounds is None:
                continue
            lo, hi = bounds
            breaks.update((lo, hi))
            for a, b in ((c0, c1), (r0, r1)):
                delta = b - a
                if delta == 0.0:
                    continue
                lower, upper = sorted((a + delta * lo, a + delta * hi))
                for boundary in range(math.ceil(lower), math.floor(upper) + 1):
                    fraction = (boundary - a) / delta
                    if lo < fraction < hi:
                        breaks.add(fraction)
        return sorted(breaks)


def _clip_segment(c0, r0, c1, r1, width, height):
    lo, hi = 0.0, 1.0
    for start, end, limit in ((c0, c1, width), (r0, r1, height)):
        delta = end - start
        if not delta:
            if not 0 <= start <= limit:
                return None
            continue
        entry, exit = sorted((-start / delta, (limit - start) / delta))
        lo, hi = max(lo, entry), min(hi, exit)
        if lo >= hi:
            return None
    return lo, hi


def line_pixel_spans(line, sampler, candidates):
    """Measure native-grid intersections along a line defined in metric units."""
    if not candidates:
        yield 0.0, line.length, None, "outside_coverage"
        return
    # Limit distortion when mapping line chords to another projected grid.
    station = 0.0
    for p0, p1 in pairwise(line.segmentize(250).coords):
        (x0, y0), (x1, y1) = p0[:2], p1[:2]
        length = math.hypot(x1 - x0, y1 - y0)
        breaks = sampler.pixel_breaks(x0, y0, x1, y1, candidates)
        for start, end in pairwise(breaks):
            midpoint = (start + end) * 0.5
            value, status = sampler.sample(
                x0 + (x1 - x0) * midpoint,
                y0 + (y1 - y0) * midpoint,
                candidates=candidates,
            )
            yield station + start * length, station + end * length, value, status
        station += length
