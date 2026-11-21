"""Read-only pilot/adoption from 32 structured Bronze records, rerun included."""

from shapely import to_wkb
from shapely.geometry import box

from flashflood_data.pipelines.flood_events.review import adoption_report, review_batch


def test_32_record_adoption_and_retry_no_duplicate_events_or_revisions():
    rows = [
        {
            "object_id": "history",
            "source_record_id": str(i),
            "event_text": f"Ngày {i % 28 + 1}/8/2026, lũ quét xảy ra tại xã A.",
            "original_fields_json": '{"source":"historical"}',
            "quality_status": "passed",
        }
        for i in range(1, 33)
    ]
    inventory = [
        {
            "object_id": "history",
            "source_id": "historical",
            "status": "available",
            "retrieved_at": "2026-10-01T00:00:00Z",
        }
    ]
    admin = [
        {
            "admin_id": "a",
            "aliases": ["xã A"],
            "geometry_wkb": to_wkb(box(0, 0, 1, 1)),
            "crs": "EPSG:4326",
        }
    ]
    basins = [
        {
            "basin_id": "b",
            "basin_version": "v1",
            "geometry_wkb": to_wkb(box(0, 0, 1, 1)),
            "crs": "EPSG:4326",
        }
    ]
    first = review_batch(
        historical_rows=rows, source_objects=inventory, admin_records=admin, basins=basins
    )
    second = review_batch(
        historical_rows=list(reversed(rows)),
        source_objects=inventory,
        admin_records=admin,
        basins=basins,
        previous_events=first["events"],
    )
    assert len(first["documents"]) == 32 and len(first["mentions"]) == 32
    assert len(first["events"]) == 28
    assert {(e["flood_event_id"], e["event_revision"]) for e in first["events"]} == {
        (e["flood_event_id"], e["event_revision"]) for e in second["events"]
    }
    report = adoption_report(second)
    assert len(report) == 32 and all(r["status"] == "linked" for r in report)
    assert all(
        r["source_record_id"] and r["document_id"] and r["mention_ids"] and r["events"]
        for r in report
    )
