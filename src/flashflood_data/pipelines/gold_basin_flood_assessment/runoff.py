"""Select one complete GFS forecast cycle for an assessment window."""

from collections import defaultdict
from datetime import timedelta
from math import isfinite

GFS_SURFACE = ("gfs_surface", "noaa_gfs_surface_flux")
HOUR = timedelta(hours=1)


def is_gfs_runoff(row):
    return (row.get("source_id"), row.get("source_product"), row["variable"]) == (
        *GFS_SURFACE, "surface_runoff",
    )


def index_gfs_cycles(rows, minimum_coverage):
    """Index the latest visible object revision within each model cycle and basin."""
    grouped = defaultdict(list)
    for row in rows:
        grouped[row["model_run_time"]].append(row)

    cycles = []
    for cycle, candidates in sorted(grouped.items(), reverse=True):
        latest = max(row["available_at"] for row in candidates)
        current = [row for row in candidates if row["available_at"] == latest]
        identities = {
            (row["source_cycle_id"], row["source_revision"], row["source_grid_version"])
            for row in current
        }
        if len(identities) != 1:
            continue
        by_end = {}
        for row in sorted(current, key=lambda item: item["business_key_hash"]):
            end = row["window_end"]
            value, coverage = row["value"], row["valid_coverage_fraction"]
            if end in by_end:
                previous = by_end[end]
                if (value, coverage) != (previous["value"], previous["valid_coverage_fraction"]):
                    raise ValueError("ambiguous equally authoritative GFS runoff hour")
                continue
            by_end[end] = row
        cycles.append((cycle, {
            end: row for end, row in by_end.items()
            if row["value"] is not None and isfinite(row["value"]) and row["value"] >= 0
            and minimum_coverage <= row["valid_coverage_fraction"] <= 1
        }))
    return tuple(cycles)


def select_gfs_window(cycles, target, window_hours):
    ends = tuple(target - lead * HOUR for lead in range(window_hours - 1, -1, -1))
    for cycle, by_end in cycles:
        if cycle <= target - window_hours * HOUR and all(end in by_end for end in ends):
            return tuple(by_end[end] for end in ends)
    return ()
