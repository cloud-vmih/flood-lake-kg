"""Conservative reuse of audited feature versions, independently per basin.

A metric cache hit alone is insufficient: the published row must have the same
policy/configuration and exact Raw/cache lineage, backed by successful Meta audit.
Hydrology is deliberately excluded until all its dependencies are fingerprinted.
"""

from collections import Counter, defaultdict

from flashflood_data.pipelines.silver_static_features.group_cache import CACHE_GROUPS


def reusable_versions(document, features, lineages, *, audited_runs):
    """Return original version/run references; never relabel or copy old rows."""
    groups = set(document["feature_groups"])
    if not groups.issubset(CACHE_GROUPS):
        return {}
    by_key = defaultdict(list)
    for row in lineages:
        by_key[(row["basin_id"], row["basin_version"], row["feature_build_version"])].append(row)
    counts = Counter((row["basin_id"], row["basin_version"], row["feature_build_version"]) for row in features)
    result = {}
    for basin in document["basins"]:
        entries = document.get("group_cache", {}).get(basin["basin_id"], {})
        if set(entries) != groups or any(not entry.get("object_id") for entry in entries.values()):
            continue
        expected = {(oid, "dem") for oid in basin["dem_object_ids"]}
        expected.update((item["object_id"], item["group"]) for item in basin.get("extra_inputs", []))
        expected.update((entry["object_id"], f"cache_{group}") for group, entry in entries.items())
        candidates = []
        for row in features:
            if (row["basin_id"], row["basin_version"]) != (basin["basin_id"], basin["basin_version"]):
                continue
            key = (row["basin_id"], row["basin_version"], row["feature_build_version"])
            if counts[key] != 1 or row["pipeline_run_id"] not in audited_runs or row["quality_status"] not in {"passed", "warning"}:
                continue
            if audited_runs[row["pipeline_run_id"]] != row["feature_build_version"]:
                continue
            evidence = by_key[key]
            actual = {(item["object_id"], item["role"]) for item in evidence}
            if actual != expected or len(evidence) != len(expected) or any(item["qa_status"] != "passed" for item in evidence):
                continue
            cache_rows = {item["role"][6:]: item for item in evidence if item["role"].startswith("cache_")}
            if any(cache_rows[group]["contribution"] != entry["signature"] for group, entry in entries.items()):
                continue
            candidates.append({name: row[name] for name in (
                "basin_id", "basin_version", "feature_build_version", "pipeline_run_id",
            )})
        if candidates:
            # All candidates have identical dependencies and policy. Stable ordering
            # is sufficient; do not infer recency from an arbitrary version hash.
            result[basin["basin_id"]] = min(candidates, key=lambda item: item["feature_build_version"])
    return result
