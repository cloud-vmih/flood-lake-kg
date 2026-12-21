"""Read a specific audited PDIR trial reference and keep its Gold identity."""

import json
from types import SimpleNamespace

from pyiceberg.expressions import EqualTo

from flashflood_data.pipelines.gold_basin_flood_assessment.models import (
    BASIN,
    CURVE_NUMBER,
    REFERENCE,
    REFERENCE_JOB,
)
from flashflood_data.pipelines.gold_scs_cn_reference.models import (
    LIVE_PDIR_KIND,
    RAIN_WINDOWS,
    SEASONAL_GROUP,
)


def load_gold_reference(runtime, approved, set_id):
    pin, meta = next(
        ((snapshot, metadata) for snapshot, metadata in runtime._audited_snapshots(REFERENCE, job=REFERENCE_JOB)
         if metadata.get("reference_set_id") == set_id),
        (None, {}),
    )
    if (meta.get("reference_set_kind") != LIVE_PDIR_KIND or meta.get("validation_status") != "experimental"
            or meta.get("reference_version") != approved["version"]
            or meta.get("scope_id") != approved["scope_id"]
            or meta.get("season_group") != SEASONAL_GROUP
            or meta.get("source_profile") != approved["profiles"]["rain_1h_mm"]
            or any(meta.get(key) != approved[key] for key in (
                "basin_version", "cn_build_version", "cn_snapshot", "dry_gap_hours", "warmup_hours",
                "initial_abstraction_ratio", "minimum_weather_coverage", "minimum_cn_coverage",
            ))):
        raise ValueError("selected audited Gold reference is incompatible with the Live PDIR configuration")
    table = runtime._table(REFERENCE)
    rows = table.scan(snapshot_id=pin, row_filter=EqualTo("reference_set_id", set_id)).to_arrow().to_pylist()
    metrics = {
        **{("rain_p99", hours): (f"rain_{hours}h_mm", "p99_mm") for hours in RAIN_WINDOWS},
        ("excess_p95", 3): ("excess_3h_mm", "p95_mm"),
    }
    thresholds = {basin: {} for basin in approved["thresholds"]}
    reference_ids = {basin: {} for basin in thresholds}
    for row in rows:
        basin = row["basin_id"]
        metric, value_column = metrics[row["reference_kind"], row["window_hours"]]
        if (metric in thresholds[basin] or row["basin_version"] != approved["basin_version"]
                or row["season"] != SEASONAL_GROUP or row["reference_set_kind"] != LIVE_PDIR_KIND
                or row["quality_status"] not in {"passed", "warning"}
                or json.loads(row["source_profile_json"]) != [meta["source_profile"]]
                or (value_column == "p95_mm" and row["cn_build_version"] != approved["cn_build_version"])):
            raise ValueError("invalid basin or profile in the pinned Gold reference")
        value = row[value_column] if row["quality_status"] == "passed" else None
        thresholds[basin][metric] = value
        reference_ids[basin][metric] = row["reference_id"] if value is not None else None
    if any(values != {name: approved["thresholds"][basin][name] for name, _ in metrics.values()}
           for basin, values in thresholds.items()):
        raise ValueError("pinned Gold thresholds differ from the approved version")
    # Keep the GFS comparison diagnostic from the approved file for the Silver fallback.
    values = {basin: {**approved["thresholds"][basin], **items} for basin, items in thresholds.items()}
    scope = SimpleNamespace(
        basin_version=approved["basin_version"], cn_build_version=approved["cn_build_version"], basin_ids=None,
    )
    basin_pin, _, basin_ids, _ = runtime._basins(scope, None)
    if set(basin_ids) != thresholds.keys():
        raise ValueError("Gold reference basin coverage differs from the audited basin geometry")
    return {
        **approved, "thresholds": values, "reference_ids": reference_ids,
        "reference_set_id": set_id, "reference_snapshot_id": pin,
        "reference_pins": {BASIN: basin_pin, CURVE_NUMBER: approved["cn_snapshot"], REFERENCE: pin},
        "artifact_sha256": meta["artifact_sha256"],
    }
