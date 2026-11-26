"""Provider-authoritative directed graph; collect only narrow ID pairs."""

from __future__ import annotations

from collections import Counter, deque
from collections.abc import Iterable
from decimal import Decimal, InvalidOperation
from typing import Any

from flashflood_data.pipelines.silver_river.models import RiverTopologyReport


def provider_identifier(value: object) -> str | None:
    """Canonical nonnegative integral ID, including 0; reject booleans/fractions."""
    if value is None or isinstance(value, bool):
        return None
    try:
        number = Decimal(str(value).strip())
        if not number.is_finite() or number < 0 or number != number.to_integral_value():
            return None
        return str(int(number))
    except (InvalidOperation, ValueError):
        return None


def analyze_river_topology(rows: Iterable[tuple[str, object]]) -> RiverTopologyReport:
    pairs = [(str(row[0]), provider_identifier(row[1])) for row in rows]
    counts = Counter(key for key, _ in pairs)
    ids = set(counts)
    links = dict(pairs)
    internal = {}
    external, terminal, missing = [], [], []
    for key, target in links.items():
        canonical = f"hydrorivers_v10:{target}"
        if target in (None, "0"):
            terminal.append(key)
            if target is None:
                missing.append(key)
        elif canonical in ids:
            internal[key] = canonical
        else:
            external.append(key)
    indegree = dict.fromkeys(ids, 0)
    for target in internal.values():
        indegree[target] += 1
    ready = deque(sorted(key for key in ids if indegree[key] == 0))
    order = []
    while ready:
        key = ready.popleft()
        order.append(key)
        target = internal.get(key)
        if target is not None:
            indegree[target] -= 1
            if indegree[target] == 0:
                ready.append(target)
    return RiverTopologyReport(
        reach_count=len(pairs),
        internal_edge_count=len(internal),
        external_reach_ids=tuple(sorted(external)),
        terminal_reach_ids=tuple(sorted(terminal)),
        missing_link_reach_ids=tuple(sorted(missing)),
        topological_order=tuple(order),
        cycle_reach_ids=tuple(sorted(ids - set(order))),
        duplicate_reach_ids=tuple(sorted(k for k, n in counts.items() if n > 1)),
    )


def build_reach_edges(
    reaches: Any, config: Any, *, rejected: Any = None
) -> tuple[Any, RiverTopologyReport]:
    """Null/0 is terminal; known external links stay null locally, never inferred."""
    from dataclasses import replace

    from pyspark.sql import functions as F

    report = analyze_river_topology(
        reaches.select("river_reach_id", "_next_down_id").toLocalIterator()
    )
    targets = reaches.select(F.col("river_reach_id").alias("_local_target")).distinct()
    joined = reaches.withColumn(
        "_provider_target", F.concat(F.lit(config.source_id + ":"), F.col("_next_down_id"))
    ).join(targets, F.col("_provider_target") == F.col("_local_target"), "left")
    if rejected is not None:
        rejected_ids = rejected.select(F.col("river_reach_id").alias("_rejected_target")).distinct()
        broken = joined.join(
            rejected_ids, F.col("_provider_target") == F.col("_rejected_target"), "inner"
        )
        report = replace(
            report,
            rejected_target_ids=tuple(
                sorted(
                    row[0] for row in broken.select("_provider_target").distinct().toLocalIterator()
                )
            ),
        )
    edges = joined.select(
        "river_version",
        F.col("river_reach_id").alias("upstream_reach_id"),
        F.when(F.col("_next_down_id") != "0", F.col("_local_target")).alias("downstream_reach_id"),
        F.lit(config.topology_version).alias("topology_version"),
        "length_km",
        F.lit(None).cast("double").alias("elevation_drop_m"),
        F.lit(None).cast("double").alias("channel_slope_m_m"),
        F.when(
            F.col("_next_down_id").isNull()
            | ((F.col("_next_down_id") != "0") & F.col("_local_target").isNull()),
            "warning",
        )
        .otherwise("passed")
        .alias("quality_status"),
        (F.col("_next_down_id").isNotNull() & (F.col("_next_down_id") != "0")).alias(
            "_has_provider_link"
        ),
        F.col("_local_target").isNotNull().alias("_target_exists"),
    )
    return edges, report
