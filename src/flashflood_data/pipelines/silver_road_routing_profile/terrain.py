"""Longitudinal road terrain from spatially supported DEM intervals."""

import json
import math
from itertools import pairwise

from shapely import from_wkb
from shapely.errors import GEOSException
from shapely.ops import transform

from flashflood_data.pipelines.silver_road_routing_profile.mountain import mountain_metrics
from flashflood_data.pipelines.silver_road_routing_profile.raster import (
    RasterSampler,
    line_pixel_spans,
)


def _weighted_p95(values, total):
    remaining = total * 0.95
    for value, weight in sorted(values):
        remaining -= weight
        if remaining <= 0:
            return value
    return max(value for value, _ in values)


def summarize_elevation(samples, *, support_m, structure=None, missing_spans=()):
    """Use adjacent supported samples, keeping gaps and ground/road distinctions."""
    length = samples[-1][0]
    flags = []
    if structure:
        flags.append(f"{structure}_grade_unknown")
        samples = [(distance, None) for distance, _ in samples]
    if length < support_m:
        flags.append("short_dem_support")

    grades = []
    ascent = descent = valid_length = 0.0
    gaps = iter(missing_spans)
    lo, hi = next(gaps, (math.inf, math.inf))
    for (start, z0), (end, z1) in pairwise(samples):
        while hi <= start + 1e-9:
            lo, hi = next(gaps, (math.inf, math.inf))
        interval = end - start
        if z0 is None or z1 is None or interval + 1e-9 < support_m or lo < end - 1e-9:
            continue
        delta = z1 - z0
        valid_length += interval
        ascent += max(0.0, delta)
        descent += max(0.0, -delta)
        grades.append((100 * delta / interval, interval))

    if not structure and valid_length == 0:
        flags.append("no_supported_dem_grade")
    elif 0 < valid_length < length - 1e-9:
        flags.append("partial_dem_coverage")

    valid_count = sum(z is not None for _, z in samples)
    profile = dict(samples)
    for start, end in missing_spans:
        profile.setdefault((start + end) / 2, None)
    return {
        "start_elevation_m": samples[0][1],
        "end_elevation_m": samples[-1][1],
        "dem_sample_count": len(samples) if not structure else 0,
        "dem_valid_sample_count": valid_count,
        "dem_supported_length_m": valid_length,
        "dem_coverage_fraction": min(1.0, valid_length / length) if length > 0 else 0.0,
        "ascent_m": ascent if grades else None,
        "descent_m": descent if grades else None,
        "forward_uphill_grade_p95_pct": _weighted_p95(
            [(max(0.0, grade), interval) for grade, interval in grades], valid_length
        )
        if grades
        else None,
        "reverse_uphill_grade_p95_pct": _weighted_p95(
            [(max(0.0, -grade), interval) for grade, interval in grades], valid_length
        )
        if grades
        else None,
        "profile_samples_json": json.dumps(
            [(d / length, z) for d, z in sorted(profile.items())],
            separators=(",", ":"),
            allow_nan=False,
        )
        if valid_count and length > 0
        else None,
        "quality_flags": flags,
    }


def sample_line(line, sampler, *, support_m, structure=None):
    length = line.length
    intervals = max(1, math.floor(length / support_m))
    samples = []
    candidates = sampler.for_metric_bounds(line.bounds)
    flags = set()
    for index in range(intervals + 1):
        distance = length * index / intervals
        value = None
        if not structure:
            point = line.interpolate(distance)
            value, status = sampler.sample(point.x, point.y, candidates=candidates)
            if status != "sampled":
                flags.add(f"dem_{status}")
        samples.append((distance, value))
    missing_spans = []
    if not structure:
        for start, end, value, status in line_pixel_spans(line, sampler, candidates):
            if value is None and end - start > 1e-9:
                flags.add(f"dem_{status}")
                if missing_spans and start <= missing_spans[-1][1] + 1e-9:
                    missing_spans[-1] = missing_spans[-1][0], end
                else:
                    missing_spans.append((start, end))
    result = summarize_elevation(
        samples, support_m=support_m, structure=structure, missing_spans=missing_spans
    )
    result["quality_flags"] = sorted(set(result["quality_flags"]) | flags)
    return result


def build_terrain_partition(rows, dem_tiles, mountain_tiles, config, lineage, *, endpoint):
    """Run the raster kernel inside each Spark partition with bounded window reads."""
    from pyproj import Transformer

    to_metric = Transformer.from_crs("EPSG:4326", config.measurement_crs, always_xy=True)
    with (
        RasterSampler(dem_tiles, config.measurement_crs, endpoint=endpoint) as dem,
        RasterSampler(mountain_tiles, config.measurement_crs, endpoint=endpoint) as mountain,
    ):
        for edge in rows:
            base = {
                "road_edge_id": edge["road_edge_id"],
                "road_version": edge["road_version"],
                "road_length_m": edge["length_m"],
                **lineage,
            }
            try:
                line = from_wkb(bytes(edge["geometry_wkb"]))
                if line.geom_type != "LineString" or edge["crs"] != "EPSG:4326":
                    raise ValueError("road terrain requires a WGS84 LineString")
                project = transform(to_metric.transform, line)
                if not math.isfinite(project.length) or project.length <= 0:
                    raise ValueError("invalid projected road length")
            except (TypeError, ValueError, GEOSException):
                yield {
                    **base,
                    **summarize_elevation([(0.0, None), (0.0, None)], support_m=1.0),
                    "mountain_fraction": None,
                    "mountain_coverage_fraction": 0.0,
                    "quality_flags": ["unsupported_road_geometry"],
                }
                continue

            structure = (
                "bridge_and_tunnel"
                if edge["bridge"] and edge["tunnel"]
                else "bridge"
                if edge["bridge"]
                else "tunnel"
                if edge["tunnel"]
                else None
            )
            support = max(
                config.dem_sample_spacing_m,
                0.0 if structure else dem.support_m(project.bounds),
            )
            grades = sample_line(project, dem, support_m=support, structure=structure)
            classes = mountain_metrics(
                project,
                mountain,
                mountain_values=config.mountain_values,
                nonmountain_values=config.nonmountain_values,
            )
            yield {
                **base,
                **grades,
                **classes,
                "quality_flags": sorted(set(grades["quality_flags"] + classes["quality_flags"])),
            }
