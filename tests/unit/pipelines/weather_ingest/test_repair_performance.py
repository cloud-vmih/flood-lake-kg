"""Runtime repair batch capacity and indexed eligibility boundaries."""

import json
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest

from flashflood_data.pipelines.weather_ingest.coverage_repair import (
    CoverageRepairItem,
    repair_plan_document,
)
from flashflood_data.pipelines.weather_ingest.runtime import WeatherRuntime
from tests.unit.pipelines.weather_ingest.test_coverage_repair import grid, row


@pytest.mark.parametrize("provider,limit", [("gsmap", 168), ("era5_land", 1), ("ifs", 24)])
def test_runtime_executes_provider_bounded_action_batch(tmp_path, provider, limit):
    registration = grid()
    start = datetime(2020, 1, 1, tzinfo=UTC)
    items = [
        CoverageRepairItem(
            source_id=provider,
            stream_id="hourly",
            asset_id=str(hour),
            object_id=str(hour),
            window_start=start + timedelta(hours=hour),
            window_end=start + timedelta(hours=hour + 1),
            requirement_digest=registration.cell_selection_digest,
            missing_indices=(0,),
            action="reparse_raw",
        )
        for hour in range(limit)
    ]
    document = repair_plan_document(items, registration, source_id=provider)
    runtime = WeatherRuntime(
        root=tmp_path,
        config=SimpleNamespace(source_id=provider, provider=provider),
        settings=SimpleNamespace(),
        inventory=SimpleNamespace(available_objects=lambda _: []),
        table_store=SimpleNamespace(),
        meta=SimpleNamespace(),
        object_store=SimpleNamespace(),
    )
    runtime._read_repair_plan_uri = lambda _: document
    result = runtime._coverage_repair_plan(
        repair_plan_uri="fixture",
        requested_limit=str(limit),
        grid=registration,
        requested_start="",
        requested_end="",
    )
    assert result["repair_reparse_object_ids"] == [str(hour) for hour in range(limit)]
    with pytest.raises(ValueError, match="object limit"):
        runtime._coverage_repair_plan(
            repair_plan_uri="fixture",
            requested_limit=str(limit + 1),
            grid=registration,
            requested_start="",
            requested_end="",
        )


def test_runtime_indexes_window_eligibility_once_and_reads_only_selected_evidence(tmp_path):
    class IndexedWindows(list):
        def __contains__(self, _):
            raise AssertionError("eligibility requires indexed membership, not repeated list scans")

    registration = grid()
    origin = datetime(2020, 1, 1, tzinfo=UTC)
    inventory = []
    for hour in range(100):
        item = row([0, 1])
        item.object_id = str(hour)
        selection = json.loads(item.selection_json)
        selection.update(
            window_start=(origin + timedelta(hours=hour)).isoformat(),
            window_end=(origin + timedelta(hours=hour + 1)).isoformat(),
        )
        item.selection_json = json.dumps(selection)
        inventory.append(item)
    calls = []

    def read(object_ids):
        calls.append(object_ids)
        return [], {}

    runtime = WeatherRuntime(
        root=tmp_path,
        config=SimpleNamespace(source_id="gsmap", spatial_scope_name="scope", streams=()),
        settings=SimpleNamespace(staging_root=tmp_path),
        inventory=SimpleNamespace(available_objects=lambda _: inventory),
        table_store=SimpleNamespace(coverage_slice_evidence=read),
        meta=SimpleNamespace(),
        object_store=SimpleNamespace(),
    )
    report = runtime.coverage_repair_report(
        start=origin,
        end=origin + timedelta(hours=100),
        limit=168,
        grid=registration,
        eligible_windows=IndexedWindows(
            [["hourly", "2020-01-03T02:00:00+00:00", "2020-01-03T03:00:00+00:00"]]
        ),
    )
    assert calls == [("50",)]
    assert [item["object_id"] for item in report["payload"]["items"]] == ["50"]


@pytest.mark.parametrize("enrichment_limit,expected_checks", [(168, 168), (None, 400)])
def test_terminal_metadata_audit_enriches_only_bounded_legacy_candidates(
    tmp_path, enrichment_limit, expected_checks
):
    origin = datetime(2020, 1, 1, tzinfo=UTC)
    inventory = []
    for hour in range(400):
        item = row()
        item.object_id = str(hour)
        item.object_uri = f"s3://raw/{hour}.npz"
        if enrichment_limit is not None and hour >= enrichment_limit:
            # Metadata must still represent these windows; this inaccessible
            # legacy URI must not be validated until its executable batch.
            item.object_uri = "invalid://not-in-this-batch"
        selection = json.loads(item.selection_json)
        selection.update(
            window_start=(origin + timedelta(hours=hour)).isoformat(),
            window_end=(origin + timedelta(hours=hour + 1)).isoformat(),
        )
        item.selection_json = json.dumps(selection)
        inventory.append(item)
    checked = []
    cache_candidates = []

    def exists(key):
        checked.append(key)
        return False

    runtime = WeatherRuntime(
        root=tmp_path,
        config=SimpleNamespace(source_id="gsmap", spatial_scope_name="scope", streams=()),
        settings=SimpleNamespace(staging_root=tmp_path),
        inventory=SimpleNamespace(available_objects=lambda _: inventory),
        table_store=SimpleNamespace(coverage_slice_evidence=lambda _: ([], {})),
        meta=SimpleNamespace(),
        object_store=SimpleNamespace(exists=exists),
    )

    def cache(rows, registration, unresolved):
        cache_candidates.append(set(unresolved))
        return {}

    runtime._provider_cache_evidence = cache
    document = runtime.coverage_repair_report(
        start=origin,
        end=origin + timedelta(hours=400),
        limit=400,
        grid=grid(),
        enrichment_limit=enrichment_limit,
    )
    assert len(document["payload"]["items"]) == 400
    assert len(checked) == expected_checks
    assert cache_candidates == [{str(hour) for hour in range(expected_checks)}]
