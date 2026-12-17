"""Export a compact, versioned dashboard reference from a frozen offline fit."""

import argparse
import json
from pathlib import Path

from flashflood_data.catalog import sha256_file
from flashflood_data.shared.basin_scope import assessment_scope_id
from flashflood_data.storage.atomic import atomic_target
from tools.calibration.fit_live_reference import SIGNALS


def export(reference_path, output):
    fit = json.loads(reference_path.read_text())
    receipt_path = reference_path.with_name("pdir-signals.json")
    pdir = json.loads(receipt_path.read_text())
    if fit["status"] != "experimental" or fit["eligible_for_operational_publish"]:
        raise ValueError("the dashboard trial expects an experimental reference")
    if fit["pdir_receipt_sha256"] != sha256_file(receipt_path):
        raise ValueError("PDIR receipt differs from the frozen fit")

    thresholds = {}
    profiles = {}
    for row in fit["basin_results"]:
        basin, signal = row["basin_id"], row["signal"]
        profile = [row[key] for key in ("source_id", "source_product", "source_grid_version")]
        if signal not in SIGNALS or profile != profiles.setdefault(signal, profile):
            raise ValueError("the dashboard trial supports one exact profile per signal")
        if signal in thresholds.setdefault(basin, {}):
            raise ValueError("duplicate basin threshold")
        thresholds[basin][signal] = row["candidate_mm"]
    if len(thresholds) != pdir["basin_count"]:
        raise ValueError("the exported reference differs from the fitted basin scope")
    document = {
        "status": "experimental",
        "version": fit["version"],
        "scope_id": assessment_scope_id(fit["basin_version"], thresholds),
        "basin_version": fit["basin_version"],
        "cn_snapshot": pdir["cn_snapshot"],
        "cn_build_version": fit["cn_build_version"],
        "dry_gap_hours": fit["dry_gap_hours"],
        "warmup_hours": pdir["warmup_hours"],
        "initial_abstraction_ratio": pdir["initial_abstraction_ratio"],
        "minimum_weather_coverage": pdir["minimum_weather_coverage"],
        "minimum_cn_coverage": pdir.get("minimum_cn_coverage", 0.95),
        "months": fit["months"],
        "profiles": profiles,
        "reference_sha256": sha256_file(reference_path),
        "thresholds": thresholds,
    }
    with atomic_target(output) as target:
        target.write_text(json.dumps(document, sort_keys=True, indent=2, allow_nan=False) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reference", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    export(args.reference, args.output)


if __name__ == "__main__":
    main()
