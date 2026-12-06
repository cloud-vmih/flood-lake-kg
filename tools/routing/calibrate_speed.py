"""Evaluate and export per-class routing speeds from measured travel-time CSV rows."""

import argparse
import csv
import hashlib
import json
from datetime import datetime
from pathlib import Path

from flashflood_data.pipelines.silver_road_routing_profile.calibration import calibrate


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("csv", type=Path)
    parser.add_argument("--cutoff", required=True, help="Timestamp separating calibration and validation")
    parser.add_argument("--minimum-edges", type=int, default=5)
    args = parser.parse_args()
    cutoff = datetime.fromisoformat(args.cutoff)
    if cutoff.tzinfo is None or args.minimum_edges < 1:
        parser.error("cutoff must include a time zone; minimum edges must be positive")
    digest = hashlib.sha256(args.csv.read_bytes()).hexdigest()
    with args.csv.open(newline="", encoding="utf-8-sig") as source:
        report = calibrate(csv.DictReader(source), cutoff=cutoff, minimum_edges=args.minimum_edges,
                           source=f"travel-measurements-sha256:{digest}")
    print(json.dumps({**report, "cutoff": cutoff.isoformat(), "source_sha256": digest}, indent=2))


if __name__ == "__main__":
    main()
