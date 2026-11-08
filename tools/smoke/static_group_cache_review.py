"""Verify real metric reuse at 30→60→30 m without publishing Silver features.

Only derived metric caches, diagnostic staging and their Meta audit are written.
The 60 m phase is a computation-only invalidation check, not a production build.
"""

import argparse
import json
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory

from shapely import from_wkb

from flashflood_data.pipelines.silver_static_features.execution_plan import build_execution_plan
from flashflood_data.pipelines.silver_static_features.models import BasinKey
from flashflood_data.pipelines.silver_static_features.raster_inputs import (
    _key,
    compute_basin_terrain,
)
from flashflood_data.pipelines.silver_static_features.runtime import StaticFeatureRuntime
from flashflood_data.shared.quality.models import QualityFinding
from flashflood_data.shared.spark.audit import SparkAudit, SparkAuditRequest
from flashflood_data.shared.spark.models import PinnedSnapshot, PublishedSnapshot
from flashflood_data.shared.spark.quality import quality_rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--basin-ids", nargs="+", default=["4120068000", "4120069620"])
    parser.add_argument("--run-id", default="static-group-cache-review-20261107")
    args = parser.parse_args()
    first = StaticFeatureRuntime()
    before = first.catalog.load_table(("silver", "dim_basin")).current_snapshot().snapshot_id
    output_snapshots_before = {
        name: first.catalog.load_table(("silver", name)).current_snapshot().snapshot_id
        for name in ("basin_static_feature", "basin_feature_lineage")
    }
    results, values = [], []
    with TemporaryDirectory(prefix="static-cache-review-") as temporary:
        for phase, resolution in (("cold", 30), ("terrain_changed", 60), ("warm", 30)):
            runtime = StaticFeatureRuntime()
            runtime.config = runtime.config.model_copy(update={"terrain_resolution_m": resolution})
            if "hydrology" in runtime.config.feature_groups or not runtime.config.enable_group_cache:
                raise ValueError("cache review requires enabled cache and four non-hydrology groups")
            run_id = f"{args.run_id}-{phase}"
            uri = runtime.plan(run_id, args.basin_ids)
            document = json.loads(runtime.store.read(_key(uri, "staging")))
            # Compute-only review intentionally visits clean basins too; the
            # production publication planner may have excluded every one of them.
            document["basins"] = document["requested_basins"]
            document["reused_publications"] = {}
            review_id = f"cache-review-{sha256(run_id.encode()).hexdigest()[:24]}-{document['build_signature'][:16]}"
            document["pipeline_run_id"] = review_id
            document["cache_counts"] = {"computed": {}, "reused": {}}
            runtime.steps_document = document
            runtime.work = Path(temporary) / phase
            runtime.work.mkdir()
            plan = build_execution_plan(
                pipeline_run_id=review_id, config=runtime.config,
                snapshots=[PinnedSnapshot(**item) for item in document["snapshots"]],
                basins=[BasinKey(basin_id=b["basin_id"], basin_version=b["basin_version"]) for b in document["basins"]],
            )
            document["build_signature"] = plan.build_signature
            audit = SparkAudit(runtime.meta)
            request = SparkAuditRequest(
                pipeline_run_id=review_id, orchestrator_run_id=run_id, job_name="static_group_cache_review",
                build_signature=plan.build_signature, config_hash=plan.config_hash,
                policy_id="static-cache-integrity-review-v1", algorithm_version=runtime.config.transform_version,
                input_snapshots=plan.snapshots, input_object_ids=tuple(sorted(document["objects"])),
                required_outputs=("meta.derived_objects",), started_at=datetime.now(UTC),
            )
            audit.start(request)
            try:
                phase_values = {}
                for basin in document["basins"]:
                    geometry = from_wkb(bytes.fromhex(basin["geometry_hex"]))
                    work = runtime.work / basin["basin_id"]
                    work.mkdir()
                    metrics = {}
                    for group in runtime.config.feature_groups:
                        def compute(group=group, basin=basin, work=work, geometry=geometry, runtime=runtime, document=document):
                            if group == "terrain":
                                return compute_basin_terrain(
                                    basin, [runtime._raw_file(document, oid, ".dem") for oid in basin["dem_object_ids"]],
                                    work, processing_crs=runtime.config.processing_crs,
                                    terrain_resolution_m=runtime.config.terrain_resolution_m,
                                )
                            return runtime._compute_source_group(basin, group, geometry)
                        metrics[group] = runtime._group_metrics(plan, basin, group, compute)
                    phase_values[basin["basin_id"]] = metrics
                table = runtime.catalog.load_table(("meta", "derived_objects"))
                snapshot = table.current_snapshot()
                output = PublishedSnapshot(
                    table="meta.derived_objects", snapshot_id=snapshot.snapshot_id,
                    row_count=table.scan().to_arrow().num_rows,
                    file_count=len({task.file.file_path for task in table.scan().plan_files()}),
                )
                evidence = quality_rows((QualityFinding(
                    rule_id="group_cache_integrity_review", rule_version="v1", severity="info", status="passed",
                    scope_key=run_id, observed_value={"cache_counts": document["cache_counts"], "feature_dq_approved": False},
                    failed_row_count=0,
                ),), pipeline_run_id=review_id, dataset_id="meta.derived_objects", checked_at=datetime.now(UTC))
                audit.finalize_success(request, (output,), quality_rows=evidence)
            except Exception as error:
                audit.finalize_failure(request, f"cache_review_{type(error).__name__.lower()}")
                raise
            result = {"phase": phase, "resolution_m": resolution, "cache_counts": document["cache_counts"],
                      "pipeline_run_id": review_id, "silver_published": False}
            results.append(result)
            values.append(phase_values)
            print(json.dumps(result, sort_keys=True), flush=True)
    assert values[0] == values[2], "warm cache differs from the same canonical 30 m computation"
    changed = results[1]["cache_counts"]
    # Repeat reviews may already have a 60 m cache; only terrain may be recomputed.
    assert set(changed["computed"]).issubset({"terrain"})
    assert not results[2]["cache_counts"]["computed"]
    after = first.catalog.load_table(("silver", "dim_basin")).current_snapshot().snapshot_id
    output_snapshots_after = {
        name: first.catalog.load_table(("silver", name)).current_snapshot().snapshot_id
        for name in output_snapshots_before
    }
    assert before == after and output_snapshots_before == output_snapshots_after
    summary = {"phases": results, "full_cached_equivalent": True, "dim_basin_snapshot_before": before,
               "dim_basin_snapshot_after": after, "silver_snapshots_unchanged": True, "silver_published": False}
    root = first.settings.staging_root / "static_group_cache_review" / sha256(args.run_id.encode()).hexdigest()[:24]
    root.mkdir(parents=True, exist_ok=True)
    (root / "review.json").write_text(json.dumps(summary, sort_keys=True, allow_nan=False), encoding="utf-8")
    print(json.dumps(summary, sort_keys=True), flush=True)


if __name__ == "__main__":
    main()
