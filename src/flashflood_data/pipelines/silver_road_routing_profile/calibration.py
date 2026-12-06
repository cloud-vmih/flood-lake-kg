"""Fit and validate speed estimates without overlap in road edges."""

from collections import defaultdict
from datetime import datetime
from math import isfinite
from statistics import median


def calibrate(records, *, cutoff, minimum_edges, source):
    groups = defaultdict(lambda: defaultdict(list))
    holdout = []
    roads_seen = set()
    for row in records:
        edge = row["road_edge_id"].strip()
        road_class = row["highway_class"].strip()
        observed = datetime.fromisoformat(row["observed_at"])
        length, elapsed = float(row["distance_m"]), float(row["duration_s"])
        if not edge or not road_class or observed.tzinfo is None or not all(
            isfinite(v) and v > 0 for v in (length, elapsed)
        ):
            raise ValueError("speed measurement must provide identity, time and positive distance/duration")
        if observed < cutoff:
            groups[road_class][edge].append(length * 3.6 / elapsed)
            roads_seen.add(edge)
        else:
            holdout.append((edge, road_class, length, elapsed))
    estimates = {}
    counts = {}
    for road_class, per_road in sorted(groups.items()):
        counts[road_class] = len(per_road)
        if len(per_road) >= minimum_edges:
            estimates[road_class] = {
                "kmh": round(median(median(values) for values in per_road.values()), 3),
                "kind": "observed", "source": source,
            }
    if any(item["kmh"] <= 0 for item in estimates.values()):
        raise ValueError("an estimated road speed is below output precision")
    errors = defaultdict(list)
    overlap = 0
    for edge, road_class, length, elapsed in holdout:
        if edge in roads_seen:
            overlap += 1
        elif road_class in estimates:
            errors[road_class].append(abs(length * 3.6 / estimates[road_class]["kmh"] - elapsed))
    return {
        "speed_kmh_by_class": estimates,
        "training_edge_count_by_class": counts,
        "heldout_errors_by_class": {
            name: {"samples": len(values), "mae_s": round(sum(values) / len(values), 3)}
            for name, values in sorted(errors.items())
        },
        "excluded_holdout_samples_with_training_edges": overlap,
    }
