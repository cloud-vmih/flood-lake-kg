"""Read-only native pilot over staged reach metadata and pinned Raw DEM; no catalog writes."""

import argparse
import json
import time
from collections import Counter
from pathlib import Path

from flashflood_data.pipelines.silver_river.hydraulic_job import prepare_hydraulics

parser = argparse.ArgumentParser()
parser.add_argument("--input", required=True)
parser.add_argument("--output", required=True)
args = parser.parse_args()
base = json.loads(Path(args.input).read_text())
for row in base["reaches"]:
    row["geometry_wkb"] = bytes.fromhex(row["geometry_wkb"])
output = Path(args.output)
output.mkdir(parents=True, exist_ok=True)
results = []
# Artifact signature is common across all matching parameter combinations.
for radius in (100.0, 300.0, 500.0):
    for area in (0.1, 0.5, 1.0):
        payload = {
            **base,
            "matching_policy": {
                **base["matching_policy"],
                "search_radius_m": radius,
                "min_contributing_area_km2": area,
            },
        }
        started = time.perf_counter()
        refs = prepare_hydraulics(payload, output_root=output / "artifacts")
        import pyarrow.parquet as pq

        diagnostics = [
            json.loads(r["diagnostic_json"])
            for r in pq.read_table(refs["reach_diagnostics_uri"]).to_pylist()
        ]
        item = {
            "radius_m": radius,
            "min_area_km2": area,
            "seconds": time.perf_counter() - started,
            "refs": refs,
            "reasons": dict(Counter(r["hydraulic_reason_code"] or "passed" for r in diagnostics)),
            "seed_diagnostics": [r for r in diagnostics if r["river_reach_id"] in base["seed_ids"]],
        }
        results.append(item)
        print(json.dumps({k: v for k, v in item.items() if k != "seed_diagnostics"}), flush=True)
(output / "pilot-results.json").write_text(
    json.dumps(
        {
            "mode": "read_only_no_publication",
            "results": results,
            "input_reaches": len(base["reaches"]),
            "domain": base["domain_bbox_wgs84"],
        },
        indent=2,
    )
)
