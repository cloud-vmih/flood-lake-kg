"""Coverage selection is independent of revision hashes and exact array order."""

import pytest

from flashflood_data.pipelines.silver_weather.revisions import select_coverage_revision_records


def record(object_id, indices, *, retrieved=1, issued=1, values=None, **changes):
    return {
        "slice_id": object_id,
        "object_id": object_id,
        "source_id": "era5_land",
        "source_product": "era5",
        "source_grid_version": "grid",
        "source_cycle_id": "jan",
        "spatial_scope_id": "local",
        "model_run_time": None,
        "variable": "total_precipitation",
        "vertical_level": "surface",
        "valid_time": "2020-01-01T02:00Z",
        "window_start": "2020-01-01T01:00Z",
        "window_end": "2020-01-01T02:00Z",
        "cell_indices": indices,
        "values": values or list(indices),
        "provider_issued_at": issued,
        "retrieved_at": retrieved,
        **changes,
    }


def test_incomplete_old_revision_cannot_win_by_hash_or_count():
    old = record("zz-old", [1, 3], retrieved=1)
    new = record("aa-new", [2, 1, 9], retrieved=2, values=[20, 10, 90])
    result = select_coverage_revision_records([old, new], [1, 2])
    assert len(result) == 1
    assert result[0]["object_id"] == "aa-new"
    assert result[0]["cell_indices"] == [1, 2]
    assert result[0]["values"] == [10, 20]


def test_new_authoritative_invalid_values_still_supersede_old_valid_values():
    old = record("old", [1, 2], retrieved=1, values=[10, 20])
    new = record("new", [1, 2], retrieved=2, values=[None, None])
    assert select_coverage_revision_records([old, new], [1, 2])[0]["object_id"] == "new"


def test_equal_authority_different_values_blocks_and_products_stay_distinct():
    first = record("first", [1, 2])
    with pytest.raises(ValueError, match="ambiguous"):
        select_coverage_revision_records([first, record("second", [1, 2], values=[3, 4])], [1, 2])
    separate = record("standard", [1, 2], source_product="standard")
    assert len(select_coverage_revision_records([first, separate], [1, 2])) == 2


def test_provider_authority_precedes_retrieval_and_legacy_superset_is_eligible():
    old = record("newer-download", [1, 2], retrieved=9, issued=1)
    new = record("newer-provider", [3, 2, 1], retrieved=2, issued=2)
    assert select_coverage_revision_records([old, new], [1, 2])[0]["object_id"] == "newer-provider"


def test_duplicate_indices_are_rejected():
    with pytest.raises(ValueError, match="duplicate"):
        select_coverage_revision_records([record("bad", [1, 1])], [1, 2])


def test_spark_selector_checks_actual_cells_before_metadata_rank():
    from types import SimpleNamespace

    from flashflood_data.pipelines.silver_weather.revisions import select_coverage_revisions

    created, dropped, queries = [], [], []

    class Frame:
        columns = tuple(record("one", [1, 2]))

        def createOrReplaceTempView(self, name):
            created.append(name)

    spark = SimpleNamespace(
        catalog=SimpleNamespace(dropTempView=dropped.append),
        sql=lambda query: queries.append(query) or "selected",
    )
    assert select_coverage_revisions(spark, Frame(), Frame(), Frame()) == "selected"
    sql = queries[0]
    assert "array_except(r.required_indices, b.cell_indices)" in sql
    assert "authority_issued DESC NULLS LAST" in sql
    assert "authority_retrieved DESC NULLS LAST" in sql
    assert "source_revision DESC" not in sql
    assert "map_from_arrays(b.cell_indices, b.values)" in sql
    assert "ambiguous equally authoritative" in sql
    assert created == list(reversed(dropped))


def test_nullable_real_metadata_timestamps_follow_nulls_last():
    from datetime import UTC, datetime
    no_issue = record("no-issue", [1, 2], issued=None,
                      retrieved=datetime(2026, 11, 8, tzinfo=UTC))
    issued = record("issued", [1, 2], issued=datetime(2026, 11, 7, tzinfo=UTC),
                    retrieved=datetime(2026, 11, 7, tzinfo=UTC))
    assert select_coverage_revision_records([no_issue, issued], [1, 2])[0]["object_id"] == "issued"


def test_new_object_supersession_reference_excludes_immutable_old_metadata():
    old = record("old", [1, 2], retrieved=9)
    new = record("new", [1, 2], retrieved=1, supersedes_object_id="old")
    assert select_coverage_revision_records([old, new], [1, 2])[0]["object_id"] == "new"
    incomplete_new = record("new", [1], supersedes_object_id="old")
    assert select_coverage_revision_records([old, incomplete_new], [1, 2]) == []
