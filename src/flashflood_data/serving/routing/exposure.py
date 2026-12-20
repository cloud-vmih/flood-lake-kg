"""Measure route length inside the pinned basin warning polygons."""

from functools import cache, lru_cache

from shapely import from_wkb, prepare, union_all
from shapely.ops import substring

from flashflood_data.serving.routing.graph import project_geometry


def basin_exposure(warnings, basins):
    @cache
    def warning_geometry(basin_ids):
        shapes = [basins[basin_id][1] for basin_id in basin_ids]
        shape = shapes[0] if len(shapes) == 1 else union_all(shapes)
        prepare(shape)
        return shape

    def overlap_length(segment, length, shape):
        if shape.covers(segment):
            return length
        return min(length, segment.intersection(shape).length)

    @lru_cache(maxsize=100_000)
    def measure(road, start, end, basin_ids):
        line = projected_road(road)
        if line is None:
            return None
        segment = (
            line if (start, end) == (0.0, 1.0) else substring(line, start, end, normalized=True)
        )
        length = segment.length
        if length <= 0:
            return None
        total = overlap_length(segment, length, warning_geometry(basin_ids))
        priority_ids = tuple(
            basin_id for basin_id in basin_ids if basins[basin_id][0] == "PRIORITY_REVIEW"
        )
        priority = (
            min(total, overlap_length(segment, length, warning_geometry(priority_ids)))
            if priority_ids
            else 0.0
        )
        scale = road.length_m * (end - start) / length
        return priority * scale, total * scale

    def arc_exposure(arc):
        basin_ids = warnings.get(arc.key)
        if not basin_ids:
            return 0.0, 0.0
        start, end = sorted((arc.start, arc.end))
        return measure(arc.road, start, end, basin_ids)

    return arc_exposure


@lru_cache(maxsize=8192)
def projected_road(road):
    geometry = from_wkb(road.geometry_wkb, on_invalid="ignore")
    if (
        geometry is None
        or geometry.geom_type != "LineString"
        or geometry.is_empty
        or not geometry.is_valid
    ):
        return None
    return project_geometry(geometry)


def route_exposure(roads, basins, covered):
    """Measure selected segments against the pinned polygons independently of routing costs."""
    shapes = [shape for _, shape in (basins or {}).values()]
    priority_shapes = [
        shape for level, shape in (basins or {}).values() if level == "PRIORITY_REVIEW"
    ]
    warnings = union_all(shapes)
    priority = union_all(priority_shapes)
    prepare(warnings)
    prepare(priority)

    @cache
    def measure_part(edge_id, start, end, length):
        line = projected_road(roads[edge_id])
        if line is None or line.length <= 0:
            return None
        segment = (
            line if (start, end) == (0.0, 1.0) else substring(line, start, end, normalized=True)
        )
        if segment.length <= 0:
            return None
        total = min(length, segment.intersection(warnings).length * length / segment.length)
        high = min(total, segment.intersection(priority).length * length / segment.length)
        return total, high

    def measure(refs):
        reason = "ASSESSMENT_UNAVAILABLE" if basins is None else None
        warning_m, priority_m = 0.0, 0.0
        for ref in refs:
            if reason:
                break
            if (ref["edge_id"], ref["direction"]) not in covered:
                reason = "ASSESSMENT_COVERAGE_INCOMPLETE"
                break
            start, end = sorted((ref["from"], ref["to"]))
            part = measure_part(ref["edge_id"], start, end, ref["length_m"])
            if part is None:
                reason = "ROAD_GEOMETRY_UNAVAILABLE"
                break
            warning_m += part[0]
            priority_m += part[1]
        return {
            "warning_distance_m": None if reason else warning_m,
            "priority_review_distance_m": None if reason else priority_m,
            "exposure_status": "UNKNOWN" if reason else "MEASURED",
            "exposure_reason": reason,
        }

    return measure
