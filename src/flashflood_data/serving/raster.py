"""Serve native weather cells from a pinned Bronze slice as Web Mercator PNG tiles."""

from collections import OrderedDict
from dataclasses import dataclass
from datetime import UTC, datetime
from io import BytesIO
from math import asinh, ceil, floor, isfinite, pi, radians, tan
from threading import Lock
from time import monotonic
from typing import Annotated, Literal

from fastapi import APIRouter, HTTPException, Query, Request, Response
from PIL import Image, ImageDraw
from pydantic import AwareDatetime

from flashflood_data.serving.access import SCOPE, check_scope
from flashflood_data.serving.impact.api import Identifier, Repository
from flashflood_data.serving.trino import sql_text
from flashflood_data.shared.dashboard_operations import record_id

router = APIRouter(prefix="/api/v1/analysis/raster")
_SIZE = 256
_MAX_CELLS = 8000
_MAX_FRAMES = 16
_TTL_SECONDS = 900
_MAX_ZOOM = 15
Source = Literal["gsmap_standard", "gsmap_now", "pdir_now", "era5_land", "ifs_openmeteo"]
# Historical and operational products remain separately selectable.
_PRODUCTS = {
    "gsmap_standard": ("gsmap", "gauge_standard_v8"),
    "gsmap_now": ("gsmap", "gauge_now_v8"),
    "pdir_now": ("pdir_now", "pdir_now_hourly"),
    "era5_land": ("era5_land", "reanalysis-era5-land"),
    "ifs_openmeteo": ("ifs_openmeteo", "ecmwf_ifs"),
}
_COLORS = (
    (203, 210, 217), (155, 237, 169), (120, 226, 245), (48, 183, 240), (22, 105, 197),
    (108, 58, 192), (179, 35, 134), (220, 75, 66),
)
_STOPS = {1: (0, 0, 0.1, 0.5, 1, 5, 15, 30), 3: (0, 0, 0.1, 0.5, 1, 10, 25, 50),
          6: (0, 0, 0.1, 0.5, 1, 15, 40, 80)}


@dataclass(frozen=True)
class Frame:
    info: dict
    cells: tuple


class RasterFrames:
    def __init__(self):
        self._frames = OrderedDict()
        self._lock = Lock()

    def put(self, key, frame):
        with self._lock:
            self._frames[key] = (monotonic() + _TTL_SECONDS, frame)
            self._frames.move_to_end(key)
            if len(self._frames) > _MAX_FRAMES:
                self._frames.popitem(last=False)

    def get(self, key):
        with self._lock:
            entry = self._frames.get(key)
            if entry is None:
                return None
            if entry[0] <= monotonic():
                self._frames.pop(key)
                return None
            self._frames.move_to_end(key)
            return entry[1]


def _pins(trino):
    rows = trino.query("""
        SELECT
          (SELECT ref.iceberg_snapshot_id
           FROM lakehouse.meta.table_snapshot_ref ref
           JOIN lakehouse.meta.pipeline_runs run ON run.pipeline_run_id = ref.pipeline_run_id
           WHERE ref.table_name IN ('bronze.weather_raster_slice', 'flood_lakehouse.bronze.weather_raster_slice')
             AND ref.role = 'output' AND run.status IN ('succeeded', 'succeeded_with_warning')
           ORDER BY run.finished_at DESC, ref.iceberg_snapshot_id DESC LIMIT 1) AS bronze_pin,
          (SELECT snapshot_id FROM lakehouse.silver."source_grid$history"
           ORDER BY made_current_at DESC LIMIT 1) AS grid_pin
    """, max_rows=1)
    if not rows or not all(rows[0].values()):
        raise HTTPException(404, "Chưa có lát raster và lưới nguồn.")
    return int(rows[0]["bronze_pin"]), int(rows[0]["grid_pin"])


def _coordinates(longitude, latitude):
    latitude = min(85.05112878, max(-85.05112878, latitude))
    return (longitude + 180) / 360, (1 - asinh(tan(radians(latitude))) / pi) / 2


def _color(value, stops):
    if value == 0:
        return (*_COLORS[0], 220)
    for index in range(len(stops) - 1, 1, -1):
        if value >= stops[index]:
            return (*_COLORS[index], 220)
    return (*_COLORS[1], 220)


def render_tile(cells, z, x, y, stops=_STOPS[1]):
    image = Image.new("RGBA", (_SIZE, _SIZE))
    draw = ImageDraw.Draw(image)
    scale = _SIZE * (1 << z)
    for (west, south, east, north), value in cells:
        left, top = _coordinates(west, north)
        right, bottom = _coordinates(east, south)
        x1, y1 = floor(left * scale) - x * _SIZE, floor(top * scale) - y * _SIZE
        x2, y2 = ceil(right * scale) - x * _SIZE - 1, ceil(bottom * scale) - y * _SIZE - 1
        if x1 < _SIZE and x2 >= 0 and y1 < _SIZE and y2 >= 0:
            draw.rectangle((max(0, x1), max(0, y1), min(_SIZE - 1, x2), min(_SIZE - 1, y2)), fill=_color(value, stops))
    buffer = BytesIO()
    image.save(buffer, format="PNG")
    return buffer.getvalue()


def _scope(request, scope_id):
    check_scope(request, scope_id)
    if scope_id != SCOPE:
        raise HTTPException(404, "Chưa có bản đồ ô gốc cho địa bàn này.")


@router.get("/frame")
def frame(request: Request, repository: Repository, scope_id: Identifier, source: Source,
          window_end: AwareDatetime | None = None):
    _scope(request, scope_id)
    bronze, grid = _pins(repository.trino)
    source_id, product = _PRODUCTS[source]
    condition = f"b.source_id = {sql_text(source_id)}"
    condition += f" AND b.source_product = {sql_text(product)}"
    variable = "total_precipitation" if source == "era5_land" else "precipitation"
    bound = (window_end or datetime.now(UTC)).astimezone(UTC)
    timestamp = f"from_iso8601_timestamp({sql_text(bound.isoformat())})"
    time_filter = (
        f"b.window_end = {timestamp} AND b.window_start >= {timestamp} - INTERVAL '1' DAY"
        if window_end else f"b.window_end <= {timestamp}"
    )
    selector = {"scope": scope_id, "source": source, "end": bound.isoformat() if window_end else None,
                "bronze": bronze, "grid": grid}
    token = record_id(selector)
    tile_url = f"/api/v1/analysis/raster/tiles/{token}/{{z}}/{{x}}/{{y}}.png"
    frames = request.app.state.raster_frames
    cached = frames.get(token)
    if cached and window_end:
        return dict(cached.info, tile_url=tile_url)

    rows = repository.trino.query(f"""
        SELECT b.slice_id, b.source_id, b.source_product, b.source_grid_version, b.spatial_scope_id,
               to_iso8601(b.window_start) AS window_start, to_iso8601(b.window_end) AS window_end,
               to_iso8601(b.model_run_time) AS model_run_time, to_iso8601(b.available_at) AS available_at,
               b.source_revision, b.unit, b.value_kind, b.quality_status, b.cell_indices, b."values"
        FROM lakehouse.bronze.weather_raster_slice FOR VERSION AS OF {bronze} b
        WHERE {condition} AND {time_filter}
          AND b.variable = {sql_text(variable)} AND b.vertical_level = 'surface'
          AND regexp_like(b.spatial_scope_id, '^sonla-l12-[a-z0-9-]+$')
          AND cardinality(b.cell_indices) BETWEEN 1 AND {_MAX_CELLS}
          AND cardinality(b.cell_indices) = cardinality(b."values")
        ORDER BY b.window_end DESC, b.available_at DESC, b.source_revision DESC, b.slice_id DESC
        LIMIT 1
    """, max_rows=1)
    if not rows:
        raise HTTPException(404, "Nguồn này chưa có lát mưa tại mốc đã chọn.")
    info = rows[0].copy()
    indices = tuple(map(int, info.pop("cell_indices")))
    values = info.pop("values")
    cells_to_read = ", ".join(map(str, sorted(set(indices))))
    # A bounded list of actual cell keys lets Trino filter grid files directly.
    locations = repository.trino.query(f"""
        SELECT cell_index, bbox_wgs84
        FROM lakehouse.silver.source_grid FOR VERSION AS OF {grid}
        WHERE source_id = {sql_text(info["source_id"])}
          AND source_grid_version = {sql_text(info["source_grid_version"])}
          AND cell_index IN ({cells_to_read})
    """, max_rows=_MAX_CELLS)
    bounds = {int(row["cell_index"]): tuple(row["bbox_wgs84"]) for row in locations
              if row["bbox_wgs84"] and len(row["bbox_wgs84"]) == 4}
    source_unit = info["unit"]
    palette_scale = 1000 if source_unit in {"m", "m/h"} else 1
    stops = _STOPS[1]
    if info.get("window_start") and info.get("window_end") and info.get("value_kind") != "rate":
        duration = datetime.fromisoformat(info["window_end"]) - datetime.fromisoformat(info["window_start"])
        stops = _STOPS.get(duration.total_seconds() / 3600, _STOPS[1])
    cells = tuple((bounds[index], float(value) * palette_scale) for index, value in zip(indices, values, strict=True)
                  if index in bounds and value is not None and float(value) >= 0 and isfinite(float(value)))
    if not cells:
        raise HTTPException(404, "Không ghép được ô có giá trị với lưới nguồn.")
    west, south, east, north = zip(*(box for box, _ in cells), strict=True)
    info.update(scope_id=scope_id, bronze_snapshot_id=str(bronze), grid_snapshot_id=str(grid),
                bounds=[min(west), min(south), max(east), max(north)], thresholds=stops,
                source_unit=source_unit, unit={"m": "mm", "m/h": "mm/h"}.get(source_unit, source_unit),
                cells_valid=len(cells), cells_total=len(indices), max_zoom=_MAX_ZOOM)
    if not window_end:
        token = record_id({**selector, "slice_id": info["slice_id"]})
        tile_url = f"/api/v1/analysis/raster/tiles/{token}/{{z}}/{{x}}/{{y}}.png"
    info["sample_url"] = f"/api/v1/analysis/raster/frames/{token}/sample"
    frames.put(token, Frame(info, cells))
    return dict(info, tile_url=tile_url)


@router.get("/tiles/{token}/{z}/{x}/{y}.png")
def tile(request: Request, token: Identifier, z: int, x: int, y: int):
    if not (0 <= z <= _MAX_ZOOM and 0 <= x < 1 << z and 0 <= y < 1 << z):
        raise HTTPException(404, "Tile nằm ngoài bản đồ.")
    frame = _authorized_frame(request, token)
    return Response(render_tile(frame.cells, z, x, y, frame.info["thresholds"]), media_type="image/png")


def _authorized_frame(request, token):
    frame = request.app.state.raster_frames.get(token)
    if frame is None:
        raise HTTPException(404, "Cần tải lại lát mưa.")
    _scope(request, frame.info["scope_id"])
    return frame


@router.get("/frames/{token}/sample")
def sample(request: Request, token: Identifier, lon: Annotated[float, Query(ge=-180, le=180)],
           lat: Annotated[float, Query(ge=-90, le=90)]):
    frame = _authorized_frame(request, token)
    value = next((value for (west, south, east, north), value in reversed(frame.cells)
                  if west <= lon < east and south < lat <= north), None)
    return {"value": value, "unit": frame.info["unit"]}
