"""Current revision selection never depends on scan order or release-name sorting."""

from datetime import UTC, datetime, timedelta

import pytest

from flashflood_data.pipelines.silver_static_features.revisions import select_static_revisions


def row(oid, seen=0, **changes):
    return {"object_id": oid, "asset_id": "dem-tile", "source_id": "dem", "source_version": "2024.1",
            "status": "available", "selection_json": '{"aoi":"sonla"}', "checksum": oid,
            "size_bytes": 100, "first_seen_at": datetime(2026, 1, 1, tzinfo=UTC) + timedelta(days=seen), **changes}


def test_latest_available_content_revision_is_order_independent():
    old, new = row("old"), row("new", 1)
    assert select_static_revisions([new, old]) == [new]
    assert select_static_revisions([old, new]) == [new]
    assert select_static_revisions([old, row("bad", 2, status="failed")]) == [old]


def test_distinct_aoi_and_assets_do_not_replace_each_other():
    old = row("old")
    other = row("other", 1, selection_json='{"aoi":"other"}')
    assert len(select_static_revisions([old, other])) == 2


def test_same_time_different_content_is_not_resolved_arbitrarily():
    with pytest.raises(ValueError, match="ambiguous"):
        select_static_revisions([row("one"), row("two")])


def test_mixed_source_releases_require_explicit_policy():
    with pytest.raises(ValueError, match="release selection"):
        select_static_revisions([row("one"), row("two", 1, source_version="2025.1")])


def test_selection_json_key_order_does_not_make_another_asset():
    old = row("old", selection_json='{"aoi":"sonla","band":1}')
    new = row("new", 1, selection_json='{"band":1,"aoi":"sonla"}')
    assert select_static_revisions([old, new]) == [new]
