import json
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace

import pytest

from flashflood_data.pipelines.static_landing.models import SourceObjectRow
from flashflood_data.pipelines.weather_ingest.config import load_weather_config
from flashflood_data.pipelines.weather_ingest.models import PlannedWeatherObject, WeatherWindow
from flashflood_data.pipelines.weather_ingest.runtime import WeatherRuntime, _matches_planned_object
from flashflood_data.shared.metadata.service import MetaRecorder
from flashflood_data.shared.quality import DataQualityBlock


def _planned() -> PlannedWeatherObject:
    start = datetime(2026, 9, 1, tzinfo=UTC)
    return PlannedWeatherObject(
        source_id="era5_land",
        source_version="v2",
        spatial_scope_id="sonla-scope-v1",
        stream_id="hourly_reanalysis",
        product="reanalysis-era5-land",
        asset_id="hourly_reanalysis-20260901T0000Z",
        window=WeatherWindow(start=start, end=start.replace(month=10)),
        variables=("total_precipitation",),
        request_fingerprint="f" * 64,
        source_cycle_id="20260901T0000Z",
        options={"aoi_bounds": (103.0, 20.0, 105.0, 22.0)},
    )


def _stored(planned: PlannedWeatherObject, **changes):
    selection = {
        "stream_id": planned.stream_id,
        "spatial_scope_id": planned.spatial_scope_id,
        "window_start": planned.window.start.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "window_end": planned.window.end.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "variables": list(planned.variables),
        "options": dict(planned.options),
    }
    selection.update(changes.pop("selection", {}))
    return SimpleNamespace(
        asset_id=planned.asset_id,
        source_version=changes.pop("source_version", planned.source_version),
        product=planned.product,
        source_type="dynamic",
        selection_json=json.dumps(selection),
        **changes,
    )


def test_inventory_coverage_requires_the_complete_expected_request_identity() -> None:
    planned = _planned()

    assert _matches_planned_object(_stored(planned), planned)
    assert not _matches_planned_object(_stored(planned, source_version="v1"), planned)
    assert not _matches_planned_object(
        _stored(planned, selection={"options": {"aoi_bounds": [103, 20, 106, 22]}}),
        planned,
    )


def test_catchup_reads_inventory_only_for_planned_product_and_hours():
    root = Path(__file__).resolve().parents[4]
    config = load_weather_config(root / "config/pipelines/weather/gsmap_standard.yaml")

    def available_objects(source_id, *, products, valid_times):
        assert source_id == "gsmap"
        assert products == ("gauge_standard_v8",)
        assert valid_times == ("2020-01-01T00:00:00Z", "2020-01-01T01:00:00Z")
        return ()

    runtime = WeatherRuntime(
        root=root, config=config, settings=SimpleNamespace(),
        inventory=SimpleNamespace(available_objects=available_objects), table_store=SimpleNamespace(),
        meta=SimpleNamespace(), object_store=SimpleNamespace(),
    )
    plan = runtime.plan_document(
        {}, {"gauge_standard": "2020-01-03T00:00:00Z"}, mode="catchup", requested_limit="2",
        spatial_scope_id="sonla-scope-v1",
    )
    assert len(plan["missing"]) == 2


def test_backfill_filters_existing_objects_before_applying_run_limit() -> None:
    root = Path(__file__).resolve().parents[4]
    config = load_weather_config(root / "config/pipelines/weather/gsmap_standard.yaml")

    def runtime(rows=()):
        return WeatherRuntime(
            root=root,
            config=config,
            settings=SimpleNamespace(),
            inventory=SimpleNamespace(available_objects=lambda _source_id, *, products: rows),
            table_store=SimpleNamespace(),
            meta=SimpleNamespace(),
            object_store=SimpleNamespace(),
        )

    initial = runtime().plan_document(
        {},
        {"gauge_standard": "2020-01-05T00:00:00+00:00"},
        mode="backfill",
        requested_start="2020-01-01T00:00:00Z",
        requested_end="2020-01-05T00:00:00Z",
        requested_limit="4",
        spatial_scope_id="sonla-scope-v1",
    )
    planned = [PlannedWeatherObject.model_validate(item) for item in initial["missing"]]

    resumed = runtime(tuple(_stored(item) for item in planned[:2])).plan_document(
        {},
        {"gauge_standard": "2020-01-05T00:00:00+00:00"},
        mode="backfill",
        requested_start="2020-01-01T00:00:00Z",
        requested_end="2020-01-05T00:00:00Z",
        requested_limit="2",
        spatial_scope_id="sonla-scope-v1",
    )

    assert [item["asset_id"] for item in resumed["missing"]] == [
        item.asset_id for item in planned[2:4]
    ]


def test_direct_backfill_recovers_existing_raw_from_only_its_requested_windows():
    root = Path(__file__).resolve().parents[4]
    config = load_weather_config(root / "config/pipelines/weather/gsmap_standard.yaml")
    seen = []

    def available_objects(source_id, *, products, valid_times):
        assert source_id == "gsmap"
        assert products == ("gauge_standard_v8",)
        assert valid_times == ("2020-01-01T00:00:00Z", "2020-01-01T01:00:00Z")
        return tuple(seen)

    runtime = WeatherRuntime(
        root=root, config=config, settings=SimpleNamespace(),
        inventory=SimpleNamespace(available_objects=available_objects), table_store=SimpleNamespace(),
        meta=SimpleNamespace(), object_store=SimpleNamespace(),
    )
    safe_ends = {"gauge_standard": "2020-01-02T00:00:00Z"}
    request = {
        "mode": "backfill", "requested_start": "2020-01-01T00:00:00Z",
        "requested_end": "2020-01-01T02:00:00Z", "spatial_scope_id": "sonla-scope-v1",
        "include_existing_objects": True,
    }
    initial = runtime.plan_document({}, safe_ends, **request)
    planned = PlannedWeatherObject.model_validate(initial["missing"][0])
    seen.append(_stored(planned, object_id="reused-raw"))

    resumed = runtime.plan_document({}, safe_ends, **request)

    assert resumed["existing_object_ids"] == ["reused-raw"]
    assert resumed["missing"] == initial["missing"][1:]


def test_fetch_does_not_write_shared_iceberg_audit_from_parallel_task(
    tmp_path: Path, monkeypatch
) -> None:
    class FailingProvider:
        def fetch(self, _planned, _target):
            raise TimeoutError("provider timed out")

    class RejectingMeta:
        def record_attempt(self, **_values):
            raise AssertionError("parallel fetch must not write Iceberg audit")

    runtime = WeatherRuntime(
        root=tmp_path,
        config=SimpleNamespace(
            source_id="era5_land",
            source_version="v2",
            provider="era5_land",
            streams=(SimpleNamespace(stream_id="hourly_reanalysis"),),
        ),
        settings=SimpleNamespace(staging_root=tmp_path),
        inventory=SimpleNamespace(),
        table_store=SimpleNamespace(),
        meta=RejectingMeta(),
        object_store=SimpleNamespace(),
    )
    monkeypatch.setattr(runtime, "provider", lambda _stream_id: FailingProvider())

    with pytest.raises(TimeoutError, match="provider timed out"):
        runtime.fetch(_planned(), "run-1")


def test_scope_malformed_payload_records_raw_quality_rejection(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    class Store:
        def __init__(self) -> None:
            self.quarantine = []

        def upsert_quarantine_rows(self, identifier, key_fields, rows):
            self.quarantine.extend(dict(row) for row in rows)
            return len(self.quarantine)

    class Meta:
        def __init__(self) -> None:
            self.runs = []
            self.qualities = []

        def record_run(self, row):
            self.runs.append(dict(row))
            return 1

        def record_qualities(self, rows):
            self.qualities.extend(dict(row) for row in rows)
            return len(self.qualities)

    payload = tmp_path / "malformed.nc"
    payload.write_bytes(b"not-netcdf")
    store = Store()
    meta = Meta()
    runtime = WeatherRuntime(
        root=Path(__file__).resolve().parents[4],
        config=SimpleNamespace(source_id="era5_land", provider="era5_land"),
        settings=SimpleNamespace(polaris_catalog="flood_lakehouse"),
        inventory=SimpleNamespace(),
        table_store=store,
        meta=meta,
        object_store=SimpleNamespace(),
    )
    fetched = SimpleNamespace(planned=SimpleNamespace(asset_id="era5-bad"), path=payload)
    monkeypatch.setattr(
        "flashflood_data.pipelines.weather_ingest.runtime.scope_fetched_object",
        lambda *_args: (_ for _ in ()).throw(ValueError("malformed provider payload")),
    )

    with pytest.raises(DataQualityBlock):
        runtime.scope_fetched(fetched, SimpleNamespace(), run_id="run-1")

    assert meta.runs[-1]["status"] == "failed_data_quality"
    assert meta.qualities[-1]["rule_id"] == "object_readable"
    assert len(store.quarantine) == 1


def test_weather_run_staging_is_path_safe_and_pipeline_specific(
    tmp_path: Path,
) -> None:
    def runtime(stream_id: str) -> WeatherRuntime:
        return WeatherRuntime(
            root=tmp_path,
            config=SimpleNamespace(
                source_id="gsmap",
                source_version="v8",
                provider="gsmap",
                streams=(SimpleNamespace(stream_id=stream_id),),
            ),
            settings=SimpleNamespace(staging_root=tmp_path),
            inventory=SimpleNamespace(),
            table_store=SimpleNamespace(),
            meta=SimpleNamespace(),
            object_store=SimpleNamespace(),
        )

    standard = runtime("standard_hourly")
    now = runtime("now_half_hourly")
    run_id = "manual__../../same-id"

    standard_path = standard.run_staging_dir(run_id)
    now_path = now.run_staging_dir(run_id)

    assert standard_path != now_path
    assert standard_path.is_relative_to(tmp_path / "weather" / "runs")
    assert run_id not in str(standard_path)


def test_cleanup_weather_staging_only_removes_the_selected_pipeline_run(
    tmp_path: Path,
) -> None:
    def runtime(stream_id: str) -> WeatherRuntime:
        return WeatherRuntime(
            root=tmp_path,
            config=SimpleNamespace(
                source_id="gsmap",
                source_version="v8",
                provider="gsmap",
                streams=(SimpleNamespace(stream_id=stream_id),),
            ),
            settings=SimpleNamespace(staging_root=tmp_path),
            inventory=SimpleNamespace(),
            table_store=SimpleNamespace(),
            meta=SimpleNamespace(),
            object_store=SimpleNamespace(),
        )

    standard = runtime("standard_hourly")
    now = runtime("now_half_hourly")
    run_id = "manual__same-id"
    standard_path = standard.run_staging_dir(run_id)
    now_path = now.run_staging_dir(run_id)
    standard_path.mkdir(parents=True)
    now_path.mkdir(parents=True)
    (standard_path / "standard.dat").write_bytes(b"standard")
    (now_path / "now.dat").write_bytes(b"now")

    result = standard.cleanup_run_staging(run_id)

    assert result["removed"] is True
    assert not standard_path.exists()
    assert now_path.exists()


def test_meta_registration_targets_weather_raster_slice_contract() -> None:
    class MemoryMeta:
        def __init__(self) -> None:
            self.datasets = []

        def register_source(self, row):
            return 1

        def register_dataset(self, row):
            self.datasets.append(row)
            return 2

    meta = MemoryMeta()
    runtime = WeatherRuntime(
        root=Path(__file__).resolve().parents[4],
        config=load_weather_config(
            Path(__file__).resolve().parents[4] / "config/pipelines/weather/gsmap_standard.yaml"
        ),
        settings=SimpleNamespace(),
        inventory=SimpleNamespace(),
        table_store=SimpleNamespace(get_meta_row=lambda *_args: None),
        meta=meta,
        object_store=SimpleNamespace(),
    )

    runtime.register_meta()

    assert meta.datasets[0]["dataset_id"] == "flood_lakehouse.bronze.weather_raster_slice"
    assert meta.datasets[0]["schema_ref"].endswith("#bronzeweather_raster_slice")


@pytest.mark.parametrize(
    ("existing_product", "first_dag"),
    [
        ("gauge_standard_v8", "now"),
        ("gauge_now_v8", "standard"),
        (None, "now"),
        (None, "standard"),
    ],
)
def test_gsmap_dags_share_source_registry_without_rewriting_legacy_metadata(
    existing_product, first_dag,
):
    root = Path(__file__).resolve().parents[4]
    standard_entry = {
        "source_id": "gsmap",
        "source_version": "v8",
        "provider": "gsmap",
        "dataset": "gauge_standard_v8",
        "license_uri": "https://sharaku.eorc.jaxa.jp/GSMaP/guide.html",
        "coverage_ref": "dataset/harmonized/aoi/hydrological_aoi.geoparquet",
        "refresh_sla_minutes": 60,
        "valid_from": datetime(2020, 1, 1, tzinfo=UTC),
        "valid_to": None,
    }
    legacy_now = {
        **standard_entry,
        "dataset": "gauge_now_v8",
        "refresh_sla_minutes": 30,
        "valid_from": datetime(2026, 1, 1, tzinfo=UTC),
    }
    key = ("meta", "source_registry"), ("gsmap", "v8")
    entries = {}
    if existing_product is not None:
        entries[key] = standard_entry if existing_product == "gauge_standard_v8" else legacy_now

    class MemoryTableStore:
        def get_meta_row(self, identifier, key_fields):
            return entries.get((identifier, tuple(key_fields.values())))

        def upsert_meta_row(self, identifier, key_fields, row):
            entries[(identifier, tuple(row[field] for field in key_fields))] = dict(row)
            return 1

    store = MemoryTableStore()
    second_dag = "now" if first_dag == "standard" else "standard"
    for dag in (first_dag, second_dag, "now"):
        config = load_weather_config(root / "config/pipelines/weather" / f"gsmap_{dag}.yaml")
        if dag == "now":
            config = config.model_copy(update={
                "streams": (config.streams[0].model_copy(
                    update={"start_at": datetime(2026, 12, 10, tzinfo=UTC)},
                ),),
            })
        runtime = WeatherRuntime(
            root=root,
            config=config,
            settings=SimpleNamespace(),
            inventory=SimpleNamespace(),
            table_store=store,
            meta=MetaRecorder(store),
            object_store=SimpleNamespace(),
        )
        runtime.register_meta()

    assert entries[key] == (legacy_now if existing_product == "gauge_now_v8" else standard_entry)
    assert sum(identifier == ("meta", "source_registry") for identifier, _ in entries) == 1
    runtime.config = runtime.config.model_copy(update={"license_uri": "https://example.org/other"})
    with pytest.raises(ValueError, match="conflicting immutable Meta registry entry"):
        runtime.register_meta()


def test_durable_weather_cleanup_returns_without_accessing_storage() -> None:
    runtime = WeatherRuntime(
        root=Path.cwd(),
        config=SimpleNamespace(source_id="era5_land", retention_class="durable"),
        settings=SimpleNamespace(),
        inventory=SimpleNamespace(),
        table_store=SimpleNamespace(),
        meta=SimpleNamespace(),
        object_store=SimpleNamespace(),
    )

    assert runtime.expire_transient_raw() == {"eligible": 0, "expired": [], "failed": {}}


def test_transient_cleanup_batches_only_its_source_and_checks_raw_deletion() -> None:
    class LifecycleBackend:
        def __init__(self) -> None:
            self.rows = {}
            self.writes = []

        def get_meta_row(self, _identifier, key):
            return self.rows.get(key["object_id"])

        def get_keyed_rows(self, _identifier, key):
            return [
                row
                for row in self.rows.values()
                if all(row[name] == value for name, value in key.items())
            ]

        def upsert_meta_row(self, _identifier, _key_fields, row):
            self.rows[row["object_id"]] = dict(row)
            self.writes.append({row["object_id"]: row["storage_status"]})
            return 1

        def get_meta_rows(self, _identifier, key_field, values):
            assert key_field == "object_id"
            return [self.rows[value] for value in values if value in self.rows]

        def upsert_meta_rows(self, _identifier, _key_fields, rows):
            self.rows.update({row["object_id"]: dict(row) for row in rows})
            self.writes.append({row["object_id"]: row["storage_status"] for row in rows})
            return 1

    class MemoryObjectStore:
        def __init__(self, object_ids) -> None:
            self.keys = {f"raw/weather/{object_id}.json" for object_id in object_ids}

        def delete(self, key):
            if key != "raw/weather/object-2.json":
                self.keys.discard(key)

        def exists(self, key):
            return key in self.keys

    from flashflood_data.pipelines.weather_ingest.lifecycle import ObjectLifecycleStore

    backend = LifecycleBackend()
    lifecycle = ObjectLifecycleStore(backend)
    published = datetime(2026, 9, 1, tzinfo=UTC)
    object_ids = ("object-1", "object-2", "other-source")
    for object_id in object_ids:
        lifecycle.register(object_id, "transient_7d", published, "landing-run")
        lifecycle.mark_bronze_evidence(object_id, 42, "passed", "edge-1", published.replace(day=2))
    backend.writes.clear()
    row = SourceObjectRow(
        object_id="object-1",
        asset_id="asset-1",
        source_id="gsmap",
        source_version="v8",
        source_type="dynamic",
        product="gauge_now_v8",
        object_uri="s3://raw/weather/object-1.json",
        manifest_uri="s3://raw/weather/object-1.json.manifest.json",
        media_type="application/json",
        size_bytes=1,
        checksum="a" * 64,
        source_uri="https://example.test",
        retrieved_at=published,
        first_seen_at=published,
        ingest_run_id="landing-run",
    )
    rows = (
        row,
        row.model_copy(update={
            "object_id": "object-2", "object_uri": "s3://raw/weather/object-2.json",
        }),
        row.model_copy(update={
            "object_id": "other-source", "source_id": "ifs_openmeteo",
            "object_uri": "s3://raw/weather/other-source.json",
        }),
    )

    def available_objects(source_id, *, object_ids=None):
        return tuple(
            item for item in rows
            if item.source_id == source_id and (object_ids is None or item.object_id in object_ids)
        )

    object_store = MemoryObjectStore(object_ids)
    runtime = WeatherRuntime(
        root=Path.cwd(),
        config=SimpleNamespace(source_id="gsmap", retention_class="transient_7d"),
        settings=SimpleNamespace(raw_bucket="raw"),
        inventory=SimpleNamespace(available_objects=available_objects),
        table_store=backend,
        meta=SimpleNamespace(),
        object_store=object_store,
    )

    result = runtime.expire_transient_raw(datetime(2026, 9, 9, tzinfo=UTC))

    assert result == {"eligible": 2, "expired": ["object-1"], "failed": {"object-2": "RuntimeError"}}
    assert object_store.keys == {"raw/weather/object-2.json", "raw/weather/other-source.json"}
    assert backend.rows["other-source"]["storage_status"] == "available"
    assert backend.writes == [
        {"object-1": "eligible_for_expiry", "object-2": "eligible_for_expiry"},
        {"object-1": "expired", "object-2": "delete_failed"},
    ]


def test_reuse_requires_actual_cells_for_legacy_and_exact_digest_for_new_request():
    from flashflood_data.pipelines.weather_ingest.grids import cell_selection_digest

    planned = _planned().model_copy(
        update={
            "cell_selection_digest": cell_selection_digest("v1", (1, 2)),
            "required_cell_count": 2,
            "source_grid_version": "v1",
            "cell_indices": (1, 2),
        }
    )
    assert not _matches_planned_object(_stored(planned), planned)
    assert not _matches_planned_object(
        _stored(planned, selection={"cell_indices": [1, 3]}), planned
    )
    assert _matches_planned_object(
        _stored(planned, selection={"cell_indices": [2, 1], "source_grid_version": "v1"}), planned
    )


@pytest.mark.parametrize("has_manifest_cells", [False, True])
def test_normal_backfill_reads_evidence_only_for_matching_legacy_objects(
    monkeypatch, has_manifest_cells
):
    from flashflood_data.pipelines.weather_ingest.grids import GridDefinition, GridRegistration

    root = Path(__file__).resolve().parents[4]
    config = load_weather_config(root / "config/pipelines/weather/gsmap_standard.yaml")
    definition = GridDefinition.create(
        source_id="gsmap",
        resolution_x=1.0,
        resolution_y=1.0,
        north=1.0,
        west=0.0,
        width=2,
        height=1,
    )
    grid = GridRegistration(
        definition.source_grid_version, "scope", {"row=0,col=0": 0, "row=0,col=1": 1}, definition
    )
    monkeypatch.setattr(
        "flashflood_data.pipelines.weather_ingest.runtime._aoi_bounds",
        lambda *_: (103.0, 20.0, 105.0, 22.0),
    )
    runtime = WeatherRuntime(
        root=root,
        config=config,
        settings=SimpleNamespace(),
        inventory=SimpleNamespace(available_objects=lambda _source_id, **_: []),
        table_store=SimpleNamespace(),
        meta=SimpleNamespace(),
        object_store=SimpleNamespace(),
    )
    kwargs = {
        "mode": "backfill",
        "requested_start": "2020-01-01T00:00:00Z",
        "requested_end": "2020-01-01T01:00:00Z",
        "requested_limit": "1",
        "spatial_scope_id": grid.scope_id,
        "grid_registration": grid,
    }
    safe = {"gauge_standard": "2020-01-01T01:00:00Z"}
    initial = runtime.plan_document({}, safe, **kwargs)
    planned = PlannedWeatherObject.model_validate(initial["missing"][0])
    selection = {"source_grid_version": grid.source_grid_version}
    if has_manifest_cells:
        selection["cell_indices"] = [0, 1]
    old = _stored(planned, object_id="legacy", selection=selection)
    outside = _stored(
        planned, object_id="outside", selection={"window_start": "2019-01-01T00:00:00Z"}
    )
    runtime.inventory = SimpleNamespace(available_objects=lambda _, **kwargs: [old, outside])
    calls = []

    def evidence(object_ids):
        calls.append(object_ids)
        return (
            [
                {
                    "object_id": "legacy",
                    "variable": planned.variables[0],
                    "valid_time": planned.window.end,
                    "cell_indices": [0, 1],
                    "source_grid_version": grid.source_grid_version,
                }
            ],
            {},
        )

    runtime.table_store = SimpleNamespace(coverage_slice_evidence=evidence)
    resumed = runtime.plan_document({}, safe, **kwargs)
    assert resumed["missing"] == []
    assert calls == ([] if has_manifest_cells else [("legacy",)])


def test_production_grid_registration_rejects_uncommitted_aoi_bundle(tmp_path):
    from pathlib import Path

    runtime = WeatherRuntime(
        root=tmp_path,
        config=SimpleNamespace(
            aoi_path=Path("aoi/hydrological_aoi.geoparquet"),
            grid_scope_path=Path("aoi/vietnam_hydrological_aoi.geoparquet"),
            streams=(),
        ),
        settings=SimpleNamespace(),
        inventory=SimpleNamespace(),
        table_store=SimpleNamespace(),
        meta=SimpleNamespace(),
        object_store=SimpleNamespace(),
    )
    with pytest.raises(ValueError, match="bundle"):
        runtime.ensure_source_grid()


@pytest.mark.parametrize("empty_actions", [False, True])
def test_coverage_retry_reads_only_matching_bounded_object_evidence(
    monkeypatch, tmp_path, empty_actions
):
    from flashflood_data.pipelines.weather_ingest.coverage_repair import (
        CoverageRepairItem,
        repair_plan_document,
    )
    from flashflood_data.pipelines.weather_ingest.grids import GridDefinition, GridRegistration

    planned = _planned()
    definition = GridDefinition.create(
        source_id="era5_land",
        resolution_x=1.0,
        resolution_y=1.0,
        north=1.0,
        west=0.0,
        width=1,
        height=1,
    )
    grid = GridRegistration(
        definition.source_grid_version, planned.spatial_scope_id, {"row=0,col=0": 0}, definition
    )
    item = CoverageRepairItem(
        source_id=planned.source_id,
        stream_id=planned.stream_id,
        asset_id=planned.asset_id,
        object_id="original",
        window_start=planned.window.start,
        window_end=planned.window.end,
        requirement_digest=grid.cell_selection_digest,
        missing_indices=(0,),
        action="skip_complete" if empty_actions else "reparse_raw",
        source_version=planned.source_version,
        product=planned.product,
        variables=planned.variables,
        options=dict(planned.options),
    )
    document = repair_plan_document([item], grid, source_id=planned.source_id)
    document["payload"]["scope_migration"] = {"accepted_legacy_scope_ids": ["legacy-scope"]}
    matching = _stored(planned, object_id="matching")
    legacy = _stored(planned, object_id="legacy", selection={"spatial_scope_id": "legacy-scope"})
    unrelated = [
        _stored(
            planned, object_id="other-month", selection={"window_start": "2020-01-01T00:00:00Z"}
        ),
        _stored(planned, object_id="other-stream", selection={"stream_id": "other"}),
        _stored(planned, object_id="other-version", source_version="other"),
        _stored(planned, object_id="other-cycle", selection={"source_cycle_id": "different"}),
        _stored(planned, object_id="other-options", selection={"options": {"model": "different"}}),
        _stored(planned, object_id="other-scope", selection={"spatial_scope_id": "other"}),
    ]
    other_product = _stored(planned, object_id="other-product")
    other_product.product = "other"
    calls = []

    def evidence(object_ids):
        calls.append(object_ids)
        return [], {}

    monkeypatch.setattr(WeatherRuntime, "_read_repair_plan_uri", lambda *_: document)
    runtime = WeatherRuntime(
        root=tmp_path,
        config=SimpleNamespace(source_id=planned.source_id, provider="era5_land"),
        settings=SimpleNamespace(),
        inventory=SimpleNamespace(
            available_objects=lambda _, **kwargs: [matching, legacy, *unrelated, other_product]
        ),
        table_store=SimpleNamespace(coverage_slice_evidence=evidence),
        meta=SimpleNamespace(),
        object_store=SimpleNamespace(),
    )
    result = runtime._coverage_repair_plan(
        repair_plan_uri="fixture",
        requested_limit="1",
        grid=grid,
        requested_start="",
        requested_end="",
    )
    assert calls == ([] if empty_actions else [("matching", "legacy")])
    assert result["missing"] == []


def test_era5_registry_deduplicates_products_across_history_and_recent_streams():
    root = Path(__file__).resolve().parents[4]
    config = load_weather_config(root / "config/pipelines/weather/era5_land.yaml")
    assert len(config.streams) == 2
    rows = []

    class StrictMeta:
        def register_source(self, row):
            # Existing registry predates the separate recent-window stream.
            assert row["dataset"] == "reanalysis-era5-land"
            rows.append(row)

        def register_dataset(self, row):
            return None

    runtime = WeatherRuntime(
        root=root,
        config=config,
        settings=SimpleNamespace(),
        inventory=SimpleNamespace(),
        table_store=SimpleNamespace(),
        meta=StrictMeta(),
        object_store=SimpleNamespace(),
    )
    assert runtime.register_meta() == {"source_snapshot": 0, "dataset_snapshot": 0}
    assert rows[0]["source_version"] == config.source_version
    assert rows[0]["valid_from"] == min(stream.start_at for stream in config.streams)


def test_source_registry_product_order_does_not_follow_stream_order():
    root = Path(__file__).resolve().parents[4]
    config = load_weather_config(root / "config/pipelines/weather/era5_land.yaml")
    first, second = config.streams
    streams = (
        first.model_copy(update={"product": "z-product"}),
        second.model_copy(update={"product": "a-product"}),
    )
    records = []

    class Meta:
        def register_source(self, row):
            records.append(row)

        def register_dataset(self, row):
            return None

    runtime = WeatherRuntime(
        root=root,
        config=config.model_copy(update={"streams": streams}),
        settings=SimpleNamespace(),
        inventory=SimpleNamespace(),
        table_store=SimpleNamespace(),
        meta=Meta(),
        object_store=SimpleNamespace(),
    )
    runtime.register_meta()
    runtime.config = config.model_copy(update={"streams": tuple(reversed(streams))})
    runtime.register_meta()
    assert records[0] == records[1]
    assert records[0]["dataset"] == "a-product,z-product"
