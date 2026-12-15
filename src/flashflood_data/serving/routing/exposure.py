"""Measure route length inside the pinned basin warning polygons."""

from functools import cache, lru_cache

from shapely import from_wkb, union_all
from shapely.ops import substring

from flashflood_data.serving.routing.graph import project_geometry


def basin_exposure(warnings, basins):
    @cache
    def warning_geometry(basin_ids):
        shapes = [basins[basin_id][1] for basin_id in basin_ids]
        return shapes[0] if len(shapes) == 1 else union_all(shapes)

    @lru_cache(maxsize=8192)
    def projected_road(road):
        geometry = from_wkb(road.geometry_wkb, on_invalid="ignore")
        if geometry is None or geometry.geom_type != "LineString" or geometry.is_empty or not geometry.is_valid:
            return None
        return project_geometry(geometry)

    @lru_cache(maxsize=8192)
    def measure(arc, basin_ids):
        line = projected_road(arc.road)
        if line is None:
            return None
        segment = substring(line, arc.start, arc.end, normalized=True)
        if segment.length <= 0:
            return None
        total = min(segment.length, segment.intersection(warning_geometry(basin_ids)).length)
        priority_ids = tuple(basin_id for basin_id in basin_ids if basins[basin_id][0] == "PRIORITY_REVIEW")
        priority = (
            min(total, segment.intersection(warning_geometry(priority_ids)).length) if priority_ids else 0.0
        )
        scale = arc.distance / segment.length
        return priority * scale, total * scale

    def arc_exposure(arc):
        basin_ids = warnings.get(arc.key)
        return measure(arc, basin_ids) if basin_ids else (0.0, 0.0)

    return arc_exposure
