"""A checkpoint may only skip scopes when its complete audit is available."""

import pytest

from flashflood_data.pipelines.flood_events.incremental import checkpoint_inputs
from flashflood_data.pipelines.flood_events.runtime import algorithm_version


def refs():
    return [
        {"table_name": name, "iceberg_snapshot_id": i, "role": "input"}
        for i, name in enumerate(
            (
                "silver.source_document",
                "silver.flood_event_mention",
                "silver.dim_basin",
                "bronze.admin_boundary_raw",
            ),
            1,
        )
    ]


def test_checkpoint_requires_all_four_distinct_inputs():
    found = checkpoint_inputs(refs(), admin_table="bronze.admin_boundary_raw")
    assert found == {r["table_name"]: r["iceberg_snapshot_id"] for r in refs()}


@pytest.mark.parametrize("mutation", ["missing", "duplicate", "wrong_role", "wrong_table"])
def test_partial_or_ambiguous_checkpoint_falls_back_to_full(mutation):
    rows = refs()
    if mutation == "missing":
        rows.pop()
    elif mutation == "duplicate":
        rows.append(dict(rows[0]))
    elif mutation == "wrong_role":
        rows[0]["role"] = "output"
    else:
        rows[0]["table_name"] = "bronze.news_article_raw"
    assert checkpoint_inputs(rows, admin_table="bronze.admin_boundary_raw") is None


def test_event_algorithm_upgrade_does_not_invalidate_mention_extraction():
    assert algorithm_version("flood_event_mentions", "c", "b") == "flood-v1:c:b"
    assert algorithm_version("silver_flood_events", "c", "b") == "flood-events-v2:c:b"
