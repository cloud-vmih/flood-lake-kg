"""Dry-run adoption report from explicit Bronze/inventory snapshots; never crawls or writes lake tables."""

import argparse
import json
from pathlib import Path

from flashflood_data.core.lakehouse import LakehouseSettings
from flashflood_data.pipelines.flood_events.review import adoption_report, review_batch
from flashflood_data.pipelines.flood_events.serialization import dumps
from flashflood_data.storage.iceberg import load_polaris_catalog


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path.cwd())
    parser.add_argument("--bronze-snapshot-id", type=int, required=True)
    parser.add_argument("--inventory-snapshot-id", type=int, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if min(args.bronze_snapshot_id, args.inventory_snapshot_id) < 1:
        parser.error("snapshot IDs must be positive")
    settings = LakehouseSettings(_env_file=args.root / ".env", project_root=args.root)
    catalog = load_polaris_catalog(settings)
    history = (
        catalog.load_table(("bronze", "historical_event_raw"))
        .scan(snapshot_id=args.bronze_snapshot_id)
        .to_arrow()
        .to_pylist()
    )
    inventory = (
        catalog.load_table(("meta", "source_objects"))
        .scan(snapshot_id=args.inventory_snapshot_id)
        .to_arrow()
        .to_pylist()
    )
    # No guessed admin boundaries: this preflight intentionally reports unresolved places.
    result = review_batch(historical_rows=history, source_objects=inventory)
    report = {
        "mode": "dry_run",
        "bronze_snapshot_id": args.bronze_snapshot_id,
        "inventory_snapshot_id": args.inventory_snapshot_id,
        "source_record_count": len(history),
        "records": adoption_report(result),
        "next_step": "Review source identities and resolve places through flood_event_mentions using pinned admin data.",
    }
    args.output.write_text(dumps(report) + "\n", encoding="utf-8")
    print(
        json.dumps(
            {"mode": "dry_run", "record_count": len(report["records"]), "output": str(args.output)}
        )
    )


if __name__ == "__main__":
    main()
