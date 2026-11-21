"""Preview name resolution against local current-admin metadata, without lake writes."""

import argparse
import hashlib
import json
from datetime import UTC, datetime
from pathlib import Path

import pyarrow.parquet as pq

from flashflood_data.pipelines.flood_events.bronze import parse_events
from flashflood_data.pipelines.flood_events.config import gazetteer_identity, load_mention_config
from flashflood_data.pipelines.flood_events.extractors.rules import RuleMentionExtractor
from flashflood_data.pipelines.flood_events.gazetteer import resolve_mention
from flashflood_data.pipelines.flood_events.normalize import normalize_source_document


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path.cwd())
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    root = args.root.resolve()
    config = load_mention_config(root / "config/pipelines/flood_events/mentions.yaml")
    if config.admin_source_id != "sonla_admin_2025" or config.admin_source_version != "2025-07-01":
        raise ValueError("local preview only supports the declared current-admin reference version")
    workbook = root / "dataset/Lu_Son_La_2020_2026.xlsx"
    admin_path = root / "dataset/harmonized/admin/admin_commune_2025.geoparquet"
    source_checksum = hashlib.sha256(workbook.read_bytes()).hexdigest()
    admin_checksum = hashlib.sha256(admin_path.read_bytes()).hexdigest()
    # Metadata only: these local IDs and labels are never canonical Raw feature IDs.
    admin = pq.read_table(
        admin_path, columns=["current_commune_code", "current_commune_name"]
    ).to_pylist()
    records = [
        {
            "admin_id": "local-reference:" + str(r["current_commune_code"]),
            "aliases": [r["current_commune_name"]],
            "valid_from": config.admin_valid_from,
            "admin_level": "commune",
            "geometry_wkb": None,
            "crs": None,
        }
        for r in admin
    ]
    names = {r["admin_id"]: r["aliases"][0] for r in records}
    source_rows = parse_events(
        workbook,
        object_id="local-file-" + source_checksum,
        run_id="local-reference-preview",
        parser_version="reference-only",
    )
    extractor = RuleMentionExtractor(
        config.extractor_version,
        gazetteer_identity(config),
        config.event_timezone,
        config.reviewed_locations,
    )
    results = []
    mentions = resolved = 0
    for row in source_rows:
        doc = normalize_source_document(
            {
                **row,
                "source_id": "local-reference",
                "document_type": "historical",
                "retrieved_at": datetime.now(UTC),
            }
        )
        found = []
        for mention in extractor.extract(doc):
            item = resolve_mention(mention, records, 1)
            mentions += 1
            resolved += item["admin_id"] is not None
            found.append(
                {
                    "place_text": item["place_text"],
                    "resolved_local_name": names.get(item["admin_id"]),
                    "review_reasons": item["quality_rule_ids"],
                    "time_precision": item["time_precision"],
                }
            )
        results.append({"source_record_id": row["source_record_id"], "mentions": found})
    report = {
        "mode": "local_reference_only",
        "lake_snapshots_verified": False,
        "geometry_approved": False,
        "canonical_events_published": False,
        "extractor_version": config.extractor_version,
        "gazetteer_version": gazetteer_identity(config),
        "admin_source_id": config.admin_source_id,
        "admin_source_version": config.admin_source_version,
        "workbook_sha256": source_checksum,
        "current_admin_sha256": admin_checksum,
        "source_rows": len(source_rows),
        "current_admin_units": len(records),
        "mentions": mentions,
        "resolved_name_mentions": resolved,
        "unresolved_mentions": mentions - resolved,
        "records": results,
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps({k: v for k, v in report.items() if k != "records"}, ensure_ascii=False))


if __name__ == "__main__":
    main()
