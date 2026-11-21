"""Review workbook places against existing local admin metadata; never writes lake tables."""

import argparse
import csv
import hashlib
import json
from collections import Counter
from pathlib import Path

from flashflood_data.pipelines.flood_events.bronze import parse_events
from flashflood_data.pipelines.flood_events.historical_review import (
    attach_source_reviews,
    review_historical_places,
)


def admin_metadata(path, *, historical):
    import pyarrow.parquet as pq

    fields = (
        ["old_admin_id", "old_admin_name", "old_district_name", "valid_from", "valid_to"]
        if historical
        else ["current_commune_code", "current_commune_name", "valid_from", "valid_to"]
    )
    rows = pq.read_table(path, columns=fields).to_pylist()
    return [
        {
            "admin_id": ("gadm_vnm_4_1:" + str(r["old_admin_id"]))
            if historical
            else ("sonla_admin_2025:" + str(r["current_commune_code"])),
            "name": r["old_admin_name"] if historical else r["current_commune_name"],
            "district": r.get("old_district_name"),
            "source_id": "gadm_vnm_4_1" if historical else "sonla_admin_2025",
            "valid_from": str(r["valid_from"]) if r["valid_from"] is not None else None,
            "valid_to": str(r["valid_to"]) if r["valid_to"] is not None else None,
        }
        for r in rows
    ]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workbook", type=Path, required=True)
    parser.add_argument("--historical-admin", type=Path, required=True)
    parser.add_argument("--current-admin", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--source-review", type=Path)
    args = parser.parse_args()
    inputs = {
        name: {"path": str(path), "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}
        for name, path in {
            "workbook": args.workbook,
            "historical_admin": args.historical_admin,
            "current_admin": args.current_admin,
        }.items()
    }
    rows = parse_events(
        args.workbook,
        object_id="local-review",
        run_id="local-review",
        parser_version="historical-v1",
    )
    report = review_historical_places(
        rows,
        historical_admin=admin_metadata(args.historical_admin, historical=True),
        current_admin=admin_metadata(args.current_admin, historical=False),
    )
    if args.source_review:
        import yaml

        report = attach_source_reviews(
            report,
            yaml.safe_load(args.source_review.read_text()),
            workbook_checksum=inputs["workbook"]["sha256"],
        )
        inputs["source_review"] = {
            "path": str(args.source_review),
            "sha256": hashlib.sha256(args.source_review.read_bytes()).hexdigest(),
        }
    summary = {
        "source_rows": len(report),
        "record_kinds": dict(Counter(r["record_kind"] for r in report)),
        "candidate_counts": dict(Counter(str(len(r["candidates"])) for r in report)),
        "review_reasons": dict(Counter(reason for r in report for reason in r["review_reasons"])),
    }
    if args.source_review:
        summary["source_review_statuses"] = dict(
            Counter(r["source_review"]["status"] for r in report if "source_review" in r)
        )
    args.output_dir.mkdir(parents=True, exist_ok=True)
    (args.output_dir / "place-candidates.json").write_text(
        json.dumps(
            {"mode": "review_only", "inputs": inputs, "summary": summary, "records": report},
            ensure_ascii=False,
            indent=2,
        )
        + "\n"
    )
    with (args.output_dir / "place-candidates.csv").open(
        "w", encoding="utf-8-sig", newline=""
    ) as stream:
        columns = [key for key in report[0] if key not in {"candidates", "source_review"}] + [
            "candidate_ids",
            "candidate_names",
            "source_review_status",
            "source_review_notes",
            "source_review_urls",
        ]
        writer = csv.DictWriter(stream, fieldnames=columns)
        writer.writeheader()
        for row in report:
            writer.writerow(
                {
                    **{k: v for k, v in row.items() if k not in {"candidates", "source_review"}},
                    "review_reasons": "; ".join(row["review_reasons"]),
                    "candidate_ids": "; ".join(c["admin_id"] for c in row["candidates"]),
                    "candidate_names": "; ".join(c["name"] for c in row["candidates"]),
                    "source_review_status": row.get("source_review", {}).get("status", ""),
                    "source_review_notes": row.get("source_review", {}).get("notes", ""),
                    "source_review_urls": "; ".join(
                        s["url"] for s in row.get("source_review", {}).get("sources", [])
                    ),
                }
            )
    print(json.dumps(summary, ensure_ascii=False))


if __name__ == "__main__":
    main()
