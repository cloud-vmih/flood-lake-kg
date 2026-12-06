"""Coverage repair plans preserve history and require exact spatial evidence."""

import json
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest

from flashflood_data.pipelines.weather_ingest.grids import GridDefinition, GridRegistration


def grid():
    definition = GridDefinition.create(
        source_id="gsmap",
        resolution_x=1.0,
        resolution_y=1.0,
        north=1.0,
        west=0.0,
        width=4,
        height=1,
    )
    return GridRegistration(
        definition.source_grid_version, "scope", {"row=0,col=0": 0, "row=0,col=1": 1}, definition
    )


def row(indices=None, **changes):
    start = datetime(2020, 1, 1, tzinfo=UTC)
    selection = {
        "stream_id": "hourly",
        "spatial_scope_id": "scope",
        "source_grid_version": grid().source_grid_version,
        "window_start": start.isoformat(),
        "window_end": (start + timedelta(hours=1)).isoformat(),
        "variables": ["precipitation"],
        "options": {},
        "cell_count": 2,
    }
    if indices is not None:
        selection["cell_indices"] = indices
    return SimpleNamespace(
        object_id="old-object",
        asset_id="old-asset",
        source_id="gsmap",
        source_version="v1",
        product="gauge",
        source_type="dynamic",
        object_uri="s3://raw/old.npz",
        checksum="a" * 64,
        size_bytes=123,
        selection_json=json.dumps(selection),
        **changes,
    )


def plan(inventory, evidence, **options):
    from flashflood_data.pipelines.weather_ingest.coverage_repair import plan_coverage_repairs

    return plan_coverage_repairs(
        inventory,
        evidence,
        grid(),
        start=datetime(2020, 1, 1, tzinfo=UTC),
        end=datetime(2020, 1, 2, tzinfo=UTC),
        limit=24,
        **options,
    )


def evidence(indices):
    return [
        {
            "object_id": "old-object",
            "variable": "precipitation",
            "valid_time": datetime(2020, 1, 1, 1, tzinfo=UTC),
            "cell_indices": indices,
            "source_grid_version": grid().source_grid_version,
        }
    ]


def test_old_window_wrong_same_count_set_is_not_complete():
    (item,) = plan([row()], evidence([0, 2]))
    assert item.missing_indices == (1,)
    assert item.action == "fetch_provider"


def test_legacy_complete_actual_cell_evidence_skips_fetch():
    (item,) = plan([row()], evidence([1, 0]))
    assert item.action == "skip_complete"
    assert item.missing_indices == ()


def test_complete_raw_is_reparsed_before_provider_fetch():
    (item,) = plan([row([0, 1])], evidence([0]))
    assert item.action == "reparse_raw"
    assert item.missing_indices == (1,)


def test_cache_requires_verified_checksum_and_coordinates():
    cache = {
        "old-object": {
            "checksum_verified": True,
            "coordinates_verified": True,
            "cell_indices": [0, 1],
            "uri": "/tmp/provider.gz",
            "checksum": "b" * 64,
        }
    }
    (item,) = plan([row()], evidence([0]), provider_cache=cache)
    assert item.action == "rescope_cached_provider"
    cache["old-object"]["coordinates_verified"] = False
    (item,) = plan([row()], evidence([0]), provider_cache=cache, provider_available=False)
    assert item.action == "unrecoverable"


def test_report_is_bounded_and_never_invents_uningested_windows():
    assert plan([], []) == ()
    with pytest.raises(ValueError, match="positive"):
        from flashflood_data.pipelines.weather_ingest.coverage_repair import plan_coverage_repairs

        plan_coverage_repairs(
            [],
            [],
            grid(),
            start=datetime(2020, 1, 1, tzinfo=UTC),
            end=datetime(2020, 1, 2, tzinfo=UTC),
            limit=0,
        )


def test_immutable_plan_checksum_detects_changes(tmp_path):
    from flashflood_data.pipelines.weather_ingest.coverage_repair import (
        read_repair_plan,
        repair_plan_document,
        write_repair_plan,
    )

    document = repair_plan_document(
        plan([row()], evidence([0])),
        grid(),
        source_id="gsmap",
        input_snapshots={"bronze.weather_raster_slice": 4},
    )
    target = tmp_path / "plan.json"
    write_repair_plan(document, target)
    assert read_repair_plan(target) == document
    write_repair_plan(document, target)
    document["payload"]["source_id"] = "other"
    with pytest.raises(ValueError, match="checksum"):
        read_repair_plan(json.dumps(document).encode())
    with pytest.raises(ValueError):
        write_repair_plan(document, target)


def test_legacy_complete_superset_is_reusable():
    (item,) = plan([row()], evidence([0, 1, 2]))
    assert item.action == "skip_complete"


def test_complete_repair_supersedes_old_incomplete_revision():
    from copy import copy

    old = row()
    newer = copy(old)
    newer.object_id = "new-object"
    newer.asset_id = "new-selection-asset"
    complete = {
        "object_id": "new-object",
        "variable": "precipitation",
        "valid_time": datetime(2020, 1, 1, 1, tzinfo=UTC),
        "cell_indices": [0, 1],
        "source_grid_version": grid().source_grid_version,
    }
    (item,) = plan([old, newer], [*evidence([0]), complete])
    assert item.action == "skip_complete"
    assert item.object_id == "new-object"


def test_complete_first_batch_does_not_hide_later_repairs():
    from copy import copy

    from flashflood_data.pipelines.weather_ingest.coverage_repair import plan_coverage_repairs

    first, later = row(), copy(row())
    later.object_id = "later"
    selection = json.loads(later.selection_json)
    selection["window_start"] = "2020-01-01T01:00:00+00:00"
    selection["window_end"] = "2020-01-01T02:00:00+00:00"
    later.selection_json = json.dumps(selection)
    items = plan_coverage_repairs(
        [first, later],
        evidence([0, 1]),
        grid(),
        start=datetime(2020, 1, 1, tzinfo=UTC),
        end=datetime(2020, 1, 2, tzinfo=UTC),
        limit=1,
    )
    assert any(item.object_id == "later" and item.action == "fetch_provider" for item in items)


def test_explicit_legacy_scope_alias_is_audited():
    old = row()
    selection = json.loads(old.selection_json)
    selection["spatial_scope_id"] = "scope-before-geometry-repair"
    old.selection_json = json.dumps(selection)
    (item,) = plan([old], evidence([0]), legacy_scope_ids={"scope-before-geometry-repair"})
    assert item.object_id == "old-object"


def test_runtime_report_uses_batched_evidence_without_watermark_or_writes(tmp_path):
    from flashflood_data.pipelines.weather_ingest.runtime import WeatherRuntime

    calls = []

    class Store:
        def published_weather_objects(self, parser_version):
            return {"old-object"}

        def coverage_slice_evidence(self, object_ids):
            calls.append(tuple(object_ids))
            return evidence([0, 1]), {"bronze.weather_raster_slice": 9}

    runtime = WeatherRuntime(
        root=tmp_path,
        config=SimpleNamespace(source_id="gsmap", spatial_scope_name="scope", streams=()),
        settings=SimpleNamespace(staging_root=tmp_path),
        inventory=SimpleNamespace(available_objects=lambda _: [row()]),
        table_store=Store(),
        meta=SimpleNamespace(),
        object_store=SimpleNamespace(),
    )
    report = runtime.coverage_repair_report(
        start=datetime(2020, 1, 1, tzinfo=UTC),
        end=datetime(2020, 1, 2, tzinfo=UTC),
        limit=1,
        grid=grid(),
    )
    assert report["payload"]["items"][0]["action"] == "skip_complete"
    assert report["payload"]["input_snapshots"]["bronze.weather_raster_slice"] == 9
    assert calls == [("old-object",)]


def test_runtime_repair_plan_requires_explicit_limit_and_keeps_watermarks(tmp_path):
    from flashflood_data.pipelines.weather_ingest.coverage_repair import (
        repair_plan_document,
        write_repair_plan,
    )
    from flashflood_data.pipelines.weather_ingest.runtime import WeatherRuntime

    target = tmp_path / "plan.json"
    write_repair_plan(
        repair_plan_document(plan([row()], evidence([0])), grid(), source_id="gsmap"), target
    )
    runtime = WeatherRuntime(
        root=tmp_path,
        config=SimpleNamespace(
            source_id="gsmap",
            source_version="v1",
            provider="gsmap",
            max_objects_per_run=24,
            streams=(
                __import__(
                    "flashflood_data.pipelines.weather_ingest.models",
                    fromlist=["WeatherStreamConfig"],
                ).WeatherStreamConfig(
                    stream_id="hourly",
                    product="gauge",
                    start_at=datetime(2020, 1, 1, tzinfo=UTC),
                    step_minutes=60,
                    chunk_minutes=60,
                    availability_lag_minutes=0,
                    variables=("precipitation",),
                    media_type="application/x-npz",
                    filename_suffix=".gz",
                    endpoint="https://example.test",
                ),
            ),
        ),
        settings=SimpleNamespace(),
        inventory=SimpleNamespace(available_objects=lambda _: []),
        table_store=SimpleNamespace(),
        meta=SimpleNamespace(),
        object_store=SimpleNamespace(),
    )
    with pytest.raises(ValueError, match="limit"):
        runtime.plan_document(
            {},
            {},
            mode="coverage_repair",
            spatial_scope_id="scope",
            repair_plan_uri=str(target),
            grid_registration=grid(),
        )
    document = runtime.plan_document(
        {},
        {},
        mode="coverage_repair",
        spatial_scope_id="scope",
        repair_plan_uri=str(target),
        requested_limit="1",
        grid_registration=grid(),
    )
    assert len(document["missing"]) == 1
    assert document["missing"][0]["repair_action"] == "fetch_provider"
    result = runtime.advance(document, [], run_id="repair")
    assert result["watermarks_updated"] == 0


def test_verified_cache_route_avoids_provider_and_rebases_staging_uri(tmp_path):
    from hashlib import sha256

    from flashflood_data.pipelines.weather_ingest.models import PlannedWeatherObject, WeatherWindow
    from flashflood_data.pipelines.weather_ingest.runtime import WeatherRuntime

    cache = tmp_path / "weather" / "legacy" / "provider.gz"
    cache.parent.mkdir(parents=True)
    cache.write_bytes(b"original-provider")
    start = datetime(2020, 1, 1, tzinfo=UTC)
    planned = PlannedWeatherObject(
        source_id="gsmap",
        source_version="v1",
        spatial_scope_id="scope",
        stream_id="hourly",
        product="gauge",
        asset_id="a",
        window=WeatherWindow(start=start, end=start + timedelta(hours=1)),
        variables=("precipitation",),
        request_fingerprint="a" * 64,
        source_cycle_id="cycle",
        repair_action="rescope_cached_provider",
        repair_evidence={
            "uri": "staging://weather/legacy/provider.gz",
            "checksum": sha256(cache.read_bytes()).hexdigest(),
            "size_bytes": cache.stat().st_size,
            "coordinates_verified": True,
            "checksum_verified": True,
        },
    )
    runtime = WeatherRuntime(
        root=tmp_path,
        config=SimpleNamespace(
            source_id="gsmap",
            source_version="v1",
            provider="gsmap",
            streams=(SimpleNamespace(stream_id="hourly", media_type="application/octet-stream"),),
        ),
        settings=SimpleNamespace(staging_root=tmp_path),
        inventory=SimpleNamespace(),
        table_store=SimpleNamespace(),
        meta=SimpleNamespace(),
        object_store=SimpleNamespace(),
    )
    (fetched,) = runtime.fetch_many((planned,), "repair", grid=grid())
    assert fetched.path.read_bytes() == cache.read_bytes()
    assert fetched.path != cache
    bad = planned.model_copy(
        update={
            "repair_evidence": {**planned.repair_evidence, "uri": "staging://weather/../../secret"}
        }
    )
    with pytest.raises(ValueError, match="path"):
        tuple(runtime.fetch_many((bad,), "repair", grid=grid()))


@pytest.mark.parametrize("publication_complete", [False, True])
def test_retry_after_raw_publish_reuses_complete_object_without_fetch(
    tmp_path, publication_complete
):
    from flashflood_data.pipelines.weather_ingest.coverage_repair import (
        repair_plan_document,
        write_repair_plan,
    )
    from flashflood_data.pipelines.weather_ingest.models import WeatherStreamConfig
    from flashflood_data.pipelines.weather_ingest.runtime import WeatherRuntime

    target = tmp_path / "plan.json"
    write_repair_plan(
        repair_plan_document(plan([row()], evidence([0])), grid(), source_id="gsmap"), target
    )
    complete = row([0, 1])
    complete.object_id = "already-published-repair"
    runtime = WeatherRuntime(
        root=tmp_path,
        config=SimpleNamespace(
            source_id="gsmap",
            source_version="v1",
            provider="gsmap",
            max_objects_per_run=24,
            streams=(
                WeatherStreamConfig(
                    stream_id="hourly",
                    product="gauge",
                    start_at=datetime(2020, 1, 1, tzinfo=UTC),
                    step_minutes=60,
                    chunk_minutes=60,
                    availability_lag_minutes=0,
                    variables=("precipitation",),
                    media_type="application/x-npz",
                    filename_suffix=".gz",
                    endpoint="https://test",
                ),
            ),
        ),
        settings=SimpleNamespace(),
        inventory=SimpleNamespace(available_objects=lambda _: [row(), complete]),
        table_store=SimpleNamespace(
            coverage_slice_evidence=lambda _: (
                [{**entry, "object_id": complete.object_id} for entry in evidence([0, 1])],
                {},
            ),
            published_weather_objects=lambda _: (
                {complete.object_id} if publication_complete else set()
            ),
        ),
        meta=SimpleNamespace(),
        object_store=SimpleNamespace(),
    )
    document = runtime.plan_document(
        {},
        {},
        mode="coverage_repair",
        spatial_scope_id="scope",
        repair_plan_uri=str(target),
        requested_limit="1",
        grid_registration=grid(),
    )
    assert document["missing"] == []
    assert document["repair_reparse_object_ids"] == (
        [] if publication_complete else ["already-published-repair"]
    )


def era5_row(start="2020-01-01T00:00:00+00:00", end="2020-02-01T00:00:00+00:00"):
    item = row()
    item.source_id = "era5_land"
    item.product = "reanalysis-era5-land"
    selection = json.loads(item.selection_json)
    selection.update(window_start=start, window_end=end, variables=["total_precipitation"])
    item.selection_json = json.dumps(selection)
    return item


def test_monthly_era5_requires_every_hour_for_every_variable():
    item = era5_row()
    actual = evidence([0, 1])
    actual[0].update(variable="total_precipitation", valid_time=datetime(2020, 1, 1, tzinfo=UTC))
    (repair,) = plan([item], actual)
    assert repair.action != "skip_complete"


def test_gsmap_now_one_timestamp_is_complete_despite_30minute_update():
    actual = evidence([0, 1])
    actual[0]["valid_time"] = datetime(2020, 1, 1, 1, tzinfo=UTC)
    (repair,) = plan([row()], actual)
    assert repair.action == "skip_complete"


def test_era5_reports_unknown_predecessor_without_adding_repair_objects():
    (repair,) = plan([era5_row()], [])
    (dependency,) = repair.silver_dependencies
    assert dependency["status"] == "unknown"
    assert dependency["valid_time"] == "2019-12-31T23:00:00+00:00"
    assert dependency["recovery_window_start"] == "2019-12-01T00:00:00+00:00"
    assert dependency["recovery_window_end"] == "2020-01-01T00:00:00+00:00"
    assert dependency["estimated_bytes"] is None
    assert dependency["automatic_download"] is False


def test_era5_predecessor_proven_only_by_matching_actual_cells_and_time():
    previous = era5_row("2019-12-01T00:00:00+00:00", "2020-01-01T00:00:00+00:00")
    previous.object_id = "previous"
    actual = evidence([0, 1])
    actual[0].update(
        object_id="previous",
        variable="total_precipitation",
        valid_time=datetime(2019, 12, 31, 23, tzinfo=UTC),
    )
    (repair,) = plan([previous, era5_row()], actual)
    assert repair.silver_dependencies[0]["status"] == "proven"
    actual[0]["cell_indices"] = [0]
    (repair,) = plan([previous, era5_row()], actual)
    assert repair.silver_dependencies[0]["status"] == "unknown"


@pytest.mark.parametrize("missing", [None, ("surface_runoff", 1)])
def test_era5_requires_each_variable_at_each_hour(missing):
    from flashflood_data.pipelines.weather_ingest.coverage_repair import complete_slice_evidence

    start = datetime(2020, 1, 1, tzinfo=UTC)
    variables = ("total_precipitation", "surface_runoff")
    actual = [
        {
            "variable": variable,
            "valid_time": start + timedelta(hours=hour),
            "cell_indices": [0, 1],
            "source_grid_version": grid().source_grid_version,
        }
        for variable in variables
        for hour in range(2)
        if (variable, hour) != missing
    ]
    assert complete_slice_evidence(
        actual,
        {0, 1},
        variables,
        grid().source_grid_version,
        source_id="era5_land",
        window_start=start,
        window_end=start + timedelta(hours=2),
    ) is (missing is None)


def test_timestamp_missing_or_wrong_cannot_prove_gsmap_coverage():
    for valid in [None, datetime(2020, 1, 1, tzinfo=UTC)]:
        actual = evidence([0, 1])
        actual[0]["valid_time"] = valid
        assert plan([row()], actual)[0].action != "skip_complete"


@pytest.mark.parametrize("campaign", [False, True])
def test_runtime_reads_predecessor_metadata_without_widening_actions(tmp_path, campaign):
    from flashflood_data.pipelines.weather_ingest.runtime import WeatherRuntime

    previous = era5_row("2019-12-01T00:00:00+00:00", "2020-01-01T00:00:00+00:00")
    previous.object_id = "previous"
    current = era5_row()
    for item in (previous, current):
        selection = json.loads(item.selection_json)
        selection["cell_indices"] = [0, 1]
        item.selection_json = json.dumps(selection)
    actual = evidence([0, 1])
    actual[0].update(
        object_id="previous",
        variable="total_precipitation",
        valid_time=datetime(2019, 12, 31, 23, tzinfo=UTC),
    )
    calls = []

    def read(object_ids):
        calls.append(object_ids)
        return actual, {"bronze.weather_raster_slice": 9}

    runtime = WeatherRuntime(
        root=tmp_path,
        config=SimpleNamespace(source_id="era5_land", spatial_scope_name="scope", streams=()),
        settings=SimpleNamespace(staging_root=tmp_path),
        inventory=SimpleNamespace(available_objects=lambda _: [previous, current]),
        table_store=SimpleNamespace(coverage_slice_evidence=read),
        meta=SimpleNamespace(),
        object_store=SimpleNamespace(),
    )
    report = runtime.coverage_repair_report(
        start=datetime(2020, 1, 1, tzinfo=UTC),
        end=datetime(2020, 2, 1, tzinfo=UTC),
        limit=1,
        grid=grid(),
        eligible_windows=(
            [["hourly", "2020-01-01T00:00:00+00:00", "2020-02-01T00:00:00+00:00"]]
            if campaign
            else None
        ),
    )
    assert calls == [("previous", "old-object")]
    (item,) = report["payload"]["items"]
    assert item["object_id"] == "old-object"
    assert item["silver_dependencies"][0]["status"] == "proven"
    assert report["payload"]["object_limit"] == 1


@pytest.mark.parametrize("ineligible", ["legacy_scope", "superseded_by", "replacement"])
def test_era5_predecessor_proof_requires_silver_eligible_scope_and_revision(ineligible):
    previous = era5_row("2019-12-01T00:00:00+00:00", "2020-01-01T00:00:00+00:00")
    previous.object_id = "previous"
    inventory = [previous, era5_row()]
    if ineligible == "legacy_scope":
        selection = json.loads(previous.selection_json)
        selection["spatial_scope_id"] = "legacy-scope"
        previous.selection_json = json.dumps(selection)
    elif ineligible == "superseded_by":
        previous.provider_metadata_json = json.dumps({"superseded_by_object_id": "replacement"})
    else:
        replacement = era5_row("2019-12-01T00:00:00+00:00", "2020-01-01T00:00:00+00:00")
        replacement.object_id = "replacement"
        replacement.provider_metadata_json = json.dumps({"supersedes_object_id": "previous"})
        inventory.append(replacement)
    actual = evidence([0, 1])
    actual[0].update(
        object_id="previous",
        variable="total_precipitation",
        valid_time=datetime(2019, 12, 31, 23, tzinfo=UTC),
    )
    (repair,) = plan(inventory, actual, legacy_scope_ids=("legacy-scope",))
    assert repair.silver_dependencies[0]["status"] == "unknown"
    assert repair.silver_dependencies[0]["evidence_object_ids"] == []


@pytest.mark.parametrize("published", [False, True])
def test_data_complete_requires_successful_publication_audit_to_skip(published):
    from flashflood_data.pipelines.weather_ingest.coverage_repair import plan_coverage_repairs

    (item,) = plan_coverage_repairs(
        [row()],
        evidence([0, 1]),
        grid(),
        start=datetime(2020, 1, 1, tzinfo=UTC),
        end=datetime(2020, 1, 2, tzinfo=UTC),
        limit=1,
        published_object_ids={"old-object"} if published else set(),
    )
    assert item.action == ("skip_complete" if published else "reparse_raw")
