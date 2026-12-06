"""Length-weighted mountain overlay in the categorical raster's native grid."""

from flashflood_data.pipelines.silver_road_routing_profile.raster import line_pixel_spans


def mountain_metrics(line, sampler, *, mountain_values, nonmountain_values=(0,)):
    total = line.length
    valid_m = mountain_m = 0.0
    classes = set(mountain_values)
    class_domain = classes | set(nonmountain_values)
    flags = set()
    candidates = sampler.for_metric_bounds(line.bounds)
    for start, end, value, status in line_pixel_spans(line, sampler, candidates):
        if value not in class_domain:
            flags.add(f"mountain_{status}" if value is None else "mountain_unrecognized_class")
            continue
        interval = end - start
        valid_m += interval
        if value in classes:
            mountain_m += interval
    if valid_m <= 0:
        flags.add("no_mountain_coverage")
    elif valid_m < total - 1e-9:
        flags.add("partial_mountain_coverage")
    return {
        "mountain_fraction": mountain_m / valid_m if valid_m else None,
        "mountain_coverage_fraction": min(1.0, valid_m / total),
        "quality_flags": sorted(flags),
    }
