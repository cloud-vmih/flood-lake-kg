"""Run a repeatable hydrology review without publishing Silver feature rows.

Run inside the Airflow image with current src mounted and core lakehouse services
available. Output is diagnostic staging; source and dim_basin tables are read-only.
"""

import argparse
import json

from shapely import from_wkb

from flashflood_data.pipelines.silver_static_features.flow import compute_flow
from flashflood_data.pipelines.silver_static_features.raster_inputs import (
    _digest,
    _key,
    compute_basin_terrain,
)
from flashflood_data.pipelines.silver_static_features.runtime import StaticFeatureRuntime
from flashflood_data.storage.atomic import atomic_target


def review(runtime, basin_ids, run_id):
    before = runtime.catalog.load_table(("silver", "dim_basin")).current_snapshot().snapshot_id
    runtime.config = runtime.config.model_copy(update={"feature_groups": ("terrain", "hydrology")})
    uri = runtime.plan(run_id, basin_ids)
    plan = json.loads(runtime.store.read(_key(uri, "staging")))
    diagnostic_root = runtime.settings.staging_root / "hydrology_review"
    root = diagnostic_root / "sink-v3" / plan["build_signature"][:24]
    root.mkdir(parents=True, exist_ok=True)
    cache = diagnostic_root / "dem-cache"
    cache.mkdir(exist_ok=True)
    reports = []
    for basin in plan["basins"]:
        reference = basin.get("outlet_reference") or {}
        endorheic = bool(basin.get("is_endorheic")) or reference.get("kind") == "endorheic"
        sinks = reference.get("sinks")
        resolved = not endorheic or (sinks and all(s.get("point") is not None for s in sinks))
        work = root / basin["basin_id"]
        work.mkdir(exist_ok=True)
        if resolved:
            files = []
            for object_id in basin["dem_object_ids"]:
                source = plan["objects"][object_id]
                candidates = [cache / f"{object_id}.dem"] + [
                    diagnostic_root / legacy / f"{object_id}.dem"
                    for legacy in ("context-v2", "classified-v2")
                ]
                local = next((p for p in candidates if p.exists()
                              and p.stat().st_size == source["size_bytes"]
                              and _digest(p) == source["checksum"]), candidates[0])
                if not local.exists() or _digest(local) != source["checksum"]:
                    with atomic_target(local) as partial:
                        runtime.store.download(_key(source["object_uri"], runtime.settings.raw_bucket), partial)
                        if partial.stat().st_size != source["size_bytes"] or _digest(partial) != source["checksum"]:
                            raise ValueError("review DEM checksum/size mismatch")
                files.append(local)
            compute_basin_terrain(
                basin, files, work, processing_crs=runtime.config.processing_crs,
                terrain_resolution_m=runtime.config.terrain_resolution_m,
                context_buffer_m=runtime.config.hydrology_context_buffer_m,
            )
        metrics, artifacts = compute_flow(
            work / "basin-dem.tif", from_wkb(bytes.fromhex(basin["geometry_hex"])), work,
            outlet_hint=reference.get("point"), snap_tolerance_m=runtime.config.outlet_snap_tolerance_m,
            min_coverage=runtime.config.min_valid_coverage_fraction,
            stream_threshold_cells=runtime.config.stream_threshold_cells,
            require_outlet_reference=True, basin_is_endorheic=endorheic, sink_references=sinks,
        )
        report = {
            "basin_id": basin["basin_id"], "basin_version": basin["basin_version"],
            "method": runtime.config.hydrology_method, "build_signature": plan["build_signature"],
            "reference": reference, "metrics": metrics, "input_snapshots": plan["snapshots"],
            "dem_object_ids": basin["dem_object_ids"], "silver_published": False,
            "artifacts": [{"role": role, "path": str(path), "checksum": _digest(path)}
                          for role, path in artifacts],
        }
        with atomic_target(work / "report.json") as partial:
            partial.write_text(json.dumps(report, sort_keys=True, allow_nan=False), encoding="utf-8")
        reports.append(report)
        print(json.dumps(report, sort_keys=True, allow_nan=False), flush=True)
    after = runtime.catalog.load_table(("silver", "dim_basin")).current_snapshot().snapshot_id
    summary = {
        "review_only": True, "silver_published": False, "basin_count": len(reports),
        "input_snapshots": plan["snapshots"], "build_signature": plan["build_signature"],
        "dim_basin_snapshot_before": before, "dim_basin_snapshot_after": after,
        "dim_basin_snapshot_unchanged": before == after,
    }
    with atomic_target(root / "review.json") as partial:
        partial.write_text(json.dumps(summary, sort_keys=True), encoding="utf-8")
    if before != after:
        raise RuntimeError("dim_basin snapshot changed during review; inspect concurrent upstream activity")
    print(json.dumps(summary, sort_keys=True), flush=True)
    return root


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--basin-ids", nargs="+", default=["4120068000", "4120069620", "4121007960"])
    parser.add_argument("--run-id", default="hydrology-review-v3-20261107")
    args = parser.parse_args()
    root = review(StaticFeatureRuntime(), args.basin_ids, args.run_id)
    print(f"Review artifacts: {root}", flush=True)


if __name__ == "__main__":
    main()
