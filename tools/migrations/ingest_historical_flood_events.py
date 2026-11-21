"""Manual historical Landing/Bronze entrypoint; use --apply to publish the printed plan."""

import argparse
import json
import os
from datetime import UTC, datetime
from pathlib import Path

from flashflood_data.pipelines.flood_events.historical_ingest import (
    HistoricalEventIngest,
    build_historical_ingest,
    load_historical_config,
)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path.cwd())
    parser.add_argument("--catalog")
    parser.add_argument(
        "--run-id", default="historical-" + datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    )
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    root = args.root.resolve()
    catalog_name = args.catalog or os.environ.get("POLARIS_CATALOG", "flood_lakehouse")
    plan = HistoricalEventIngest.preview(root, load_historical_config(root), catalog_name)
    print(json.dumps({"phase": "plan", **plan}), flush=True)
    if args.apply:
        service = build_historical_ingest(root, catalog_name=catalog_name)
        landed = service.land(run_id=args.run_id)
        result = service.bronze(landed["object_id"], run_id=args.run_id)
        payload = {"phase": "result", "raw": landed, "bronze": result}
        if args.output:
            args.output.parent.mkdir(parents=True, exist_ok=True)
            args.output.write_text(json.dumps(payload, indent=2) + "\n")
        print(json.dumps(payload), flush=True)


if __name__ == "__main__":
    main()
