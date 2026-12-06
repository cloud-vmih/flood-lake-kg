"""Worklist preparation reads one stable metadata view without touching payloads."""

import json
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pyarrow as pa
import pytest

from flashflood_data.pipelines.weather_ingest.grids import GridDefinition, GridRegistration
from flashflood_data.pipelines.weather_ingest.runtime import WeatherRuntime

START = datetime(2020, 1, 1, tzinfo=UTC)
SNAPSHOTS = {
    "meta.source_objects": 10,
    "bronze.weather_raster_slice": 20,
    "meta.lineage_edges": 30,
    "meta.pipeline_runs": 40,
}


def runtime_for(tmp_path):
    definition = GridDefinition.create(
        source_id="gsmap",
        resolution_x=1.0,
        resolution_y=1.0,
        north=1.0,
        west=0.0,
        width=2,
        height=1,
    )
    grid = GridRegistration(definition.source_grid_version, "scope", {"row=0,col=0": 0}, definition)
    selection = {
        "stream_id": "hourly",
        "spatial_scope_id": "scope",
        "source_grid_version": grid.source_grid_version,
        "window_start": START.isoformat(),
        "window_end": (START + timedelta(hours=1)).isoformat(),
        "variables": ["precipitation"],
        "options": {},
    }
    row = SimpleNamespace(
        object_id="old",
        asset_id="asset",
        source_id="gsmap",
        source_version="v1",
        product="gauge",
        source_type="dynamic",
        selection_json=json.dumps(selection),
        object_uri="s3://raw/old",
        checksum="a" * 64,
        size_bytes=1,
    )
    scans, discoveries = [], []

    class Table:
        def __init__(self, key):
            self.key = key
            self.snapshot = SNAPSHOTS[key]
            self.expired = set()

        def refresh(self):
            pass

        def current_snapshot(self):
            return SimpleNamespace(snapshot_id=self.snapshot)

        def snapshot_by_id(self, snapshot_id):
            return None if snapshot_id in self.expired else SimpleNamespace(snapshot_id=snapshot_id)

        def scan(self, **kwargs):
            scans.append((self.key, kwargs))
            if self.key == "bronze.weather_raster_slice":
                rows = [
                    {
                        "object_id": "old",
                        "variable": "precipitation",
                        "valid_time": START + timedelta(hours=1),
                        "cell_indices": [0],
                        "source_grid_version": grid.source_grid_version,
                        "parser_version": "v1",
                    }
                ]
            elif self.key == "meta.lineage_edges":
                rows = [
                    {
                        "input_object_id": "old",
                        "input_kind": "raw_object",
                        "pipeline_run_id": "run",
                        "mapping_version": "v1",
                        "output_table": "flood_lakehouse.bronze.weather_raster_slice",
                    }
                ]
            else:
                rows = [{"pipeline_run_id": "run", "status": "succeeded", "published_at": START}]
            arrow = pa.Table.from_pylist(rows)
            return SimpleNamespace(
                to_arrow=lambda: arrow, to_arrow_batch_reader=lambda: iter(arrow.to_batches())
            )

    tables = {key: Table(key) for key in SNAPSHOTS}

    def available(source_id, **kwargs):
        discoveries.append(kwargs)
        return (row,)

    def forbidden(*args, **kwargs):
        pytest.fail("preparation touched Raw or provider cache")

    runtime = WeatherRuntime(
        root=tmp_path,
        config=SimpleNamespace(
            source_id="gsmap",
            source_version="v1",
            parser_version="v1",
            spatial_scope_name="scope",
            streams=(),
        ),
        settings=SimpleNamespace(staging_root=tmp_path),
        inventory=SimpleNamespace(table=tables["meta.source_objects"], available_objects=available),
        table_store=SimpleNamespace(
            catalog=SimpleNamespace(load_table=lambda identifier: tables[".".join(identifier)])
        ),
        meta=SimpleNamespace(),
        object_store=SimpleNamespace(exists=forbidden, download=forbidden),
    )
    runtime._provider_cache_evidence = forbidden
    return runtime, grid, tables, discoveries, scans


def report(runtime, grid, stream_id="hourly"):
    return runtime.coverage_repair_report(
        start=START,
        end=START + timedelta(hours=1),
        limit=500,
        grid=grid,
        eligible_windows=[[stream_id, START.isoformat(), (START + timedelta(hours=1)).isoformat()]],
        metadata_only=True,
        enrichment_limit=0,
    )


def test_discovery_pins_every_table_and_scans_inventory_once(tmp_path):
    runtime, grid, tables, discoveries, scans = runtime_for(tmp_path)
    with runtime.repair_discovery_session() as refs:
        first = report(runtime, grid)
        for table in tables.values():
            table.snapshot += 100
        second = report(runtime, grid)
    assert refs == SNAPSHOTS
    assert first["payload"]["input_snapshots"] == second["payload"]["input_snapshots"] == refs
    assert first["payload"]["items"][0]["action"] == "skip_complete"
    assert discoveries == [{"snapshot_id": 10}]
    assert all(kwargs["snapshot_id"] == refs[key] for key, kwargs in scans)
    assert all("values" not in kwargs["selected_fields"] for _, kwargs in scans)
    assert first["payload"]["candidate_object_ids"] == ["old"]


def test_expired_snapshot_blocks_resume_before_inventory_discovery(tmp_path):
    runtime, _, tables, discoveries, _ = runtime_for(tmp_path)
    tables["meta.pipeline_runs"].expired.add(40)
    with (
        pytest.raises(ValueError, match="snapshot.*40|40.*snapshot"),
        runtime.repair_discovery_session(SNAPSHOTS),
    ):
        pass
    assert discoveries == []


def test_partial_snapshot_contract_is_rejected(tmp_path):
    runtime, _, _, discoveries, _ = runtime_for(tmp_path)
    with (
        pytest.raises(ValueError, match="snapshot"),
        runtime.repair_discovery_session({"meta.source_objects": 10}),
    ):
        pass
    assert discoveries == []


def test_snapshot_expiring_between_chunks_never_repins(tmp_path):
    runtime, grid, tables, _, _ = runtime_for(tmp_path)
    with runtime.repair_discovery_session():
        report(runtime, grid)
        tables["bronze.weather_raster_slice"].expired.add(20)
        with pytest.raises(ValueError, match="snapshot.*20|20.*snapshot"):
            report(runtime, grid)


def test_worklist_retry_finds_published_revision_with_bounded_inventory_lookup(tmp_path):
    runtime, grid, _, discoveries, _ = runtime_for(tmp_path)
    runtime.config.provider = "gsmap"
    with runtime.repair_discovery_session():
        document = report(runtime, grid)
    payload = document["payload"]
    payload["items"][0]["action"] = "fetch_provider"
    payload["items"][0]["object_id"] = "stale-revision"
    payload["execution_mode"] = "worklist_v1"
    payload["candidate_object_ids"] = ["stale-revision"]
    runtime._read_repair_plan_uri = lambda _: document
    discoveries.clear()
    result = runtime._coverage_repair_plan(
        repair_plan_uri="plan",
        requested_limit="1",
        grid=grid,
        requested_start="",
        requested_end="",
    )
    assert result["missing"] == []
    assert result["repair_reparse_object_ids"] == []
    assert result["confirmed_object_ids"] == ["old"]
    assert result["input_snapshots"] == SNAPSHOTS
    assert discoveries[0]["object_ids"] == ("stale-revision",)
    assert "2020-01-01T00:00:00Z" in discoveries[0]["valid_times"]
    assert len(discoveries) == 1


@pytest.mark.parametrize(
    ("stream_id", "product"), [("standard_hourly", "gauge"), ("now_hourly", "now")]
)
def test_real_iceberg_snapshot_pin_and_bounded_revision_replay(tmp_path, stream_id, product):
    from pyiceberg.catalog.sql import SqlCatalog

    from flashflood_data.shared.contracts import SourceObjectRow
    from flashflood_data.storage.iceberg import SourceObjectInventory

    runtime, grid, _, _, _ = runtime_for(tmp_path)
    runtime.config.provider = "gsmap"
    catalog = SqlCatalog(
        "fixture", uri="sqlite:///:memory:", warehouse=(tmp_path / "warehouse").as_uri()
    )
    for namespace in ("meta", "bronze"):
        catalog.create_namespace(namespace)
    inventory = SourceObjectInventory(catalog)
    base = next(iter(runtime.inventory.available_objects("gsmap")))
    selection = json.loads(base.selection_json)
    selection["stream_id"] = stream_id

    def raw(object_id):
        return SourceObjectRow(
            object_id=object_id,
            asset_id=f"asset-{object_id}",
            source_id="gsmap",
            source_version="v1",
            source_type="dynamic",
            product=product,
            object_uri=f"s3://raw/{object_id}",
            manifest_uri=f"s3://raw/{object_id}.json",
            media_type="application/octet-stream",
            size_bytes=1,
            checksum="a" * 64,
            source_uri="https://example.invalid",
            valid_time="2020-01-01T00:00:00Z",
            retrieved_at=START,
            first_seen_at=START,
            ingest_run_id=object_id,
            selection_json=json.dumps(selection),
        )

    def records(object_id, complete):
        return {
            "bronze.weather_raster_slice": [
                {
                    "object_id": object_id,
                    "slice_id": object_id,
                    "variable": "precipitation",
                    "valid_time": START + timedelta(hours=1),
                    "cell_indices": [0] if complete else [1],
                    "source_grid_version": grid.source_grid_version,
                    "parser_version": "v1",
                    "spatial_scope_id": "scope",
                    "window_start": START,
                    "window_end": START + timedelta(hours=1),
                    "source_revision": "v1",
                }
            ],
            "meta.lineage_edges": [
                {
                    "input_object_id": object_id,
                    "input_kind": "raw_object",
                    "pipeline_run_id": object_id,
                    "mapping_version": "v1",
                    "output_table": "flood_lakehouse.bronze.weather_raster_slice",
                }
            ],
            "meta.pipeline_runs": [
                {
                    "pipeline_run_id": object_id,
                    "status": "succeeded",
                    "published_at": START,
                }
            ],
        }

    inventory.register_many([raw("old")])
    for name, rows in records("old", False).items():
        arrow = pa.Table.from_pylist(rows)
        table = catalog.create_table(tuple(name.split(".")), schema=arrow.schema)
        table.append(arrow)
    runtime.inventory = inventory
    runtime.table_store = SimpleNamespace(catalog=catalog)
    with runtime.repair_discovery_session() as original:
        first = report(runtime, grid, stream_id)
        inventory.register_many([raw("new")])
        for name, rows in records("new", True).items():
            catalog.load_table(tuple(name.split("."))).append(pa.Table.from_pylist(rows))
        second = report(runtime, grid, stream_id)
    assert first == second
    assert first["payload"]["items"][0]["action"] == "fetch_provider"
    assert first["payload"]["items"][0]["candidate_object_ids"] == ["old"]
    first["payload"]["execution_mode"] = "worklist_v1"
    runtime._read_repair_plan_uri = lambda _: first
    result = runtime._coverage_repair_plan(
        repair_plan_uri="plan",
        requested_limit="1",
        grid=grid,
        requested_start="",
        requested_end="",
    )
    assert result["missing"] == result["repair_reparse_object_ids"] == []
    assert result["confirmed_object_ids"] == ["new"]
    assert all(result["input_snapshots"][name] != original[name] for name in original)


def test_pinned_table_disappearance_blocks_instead_of_returning_empty_evidence(tmp_path):
    from pyiceberg.exceptions import NoSuchTableError

    runtime, grid, _, _, _ = runtime_for(tmp_path)
    with runtime.repair_discovery_session():
        report(runtime, grid)

        def missing(_):
            raise NoSuchTableError("dropped")

        runtime.table_store.catalog.load_table = missing
        with pytest.raises(ValueError, match="snapshot unavailable"):
            report(runtime, grid)


def test_empty_pinned_bronze_remains_empty_after_first_publication(tmp_path):
    runtime, grid, tables, _, scans = runtime_for(tmp_path)
    tables["bronze.weather_raster_slice"].current_snapshot = lambda: None
    with runtime.repair_discovery_session() as refs:
        tables["bronze.weather_raster_slice"].current_snapshot = lambda: SimpleNamespace(
            snapshot_id=120
        )
        document = report(runtime, grid)
    assert refs["bronze.weather_raster_slice"] is None
    assert document["payload"]["items"][0]["action"] == "fetch_provider"
    assert scans == []


def test_preparation_reuses_window_index_instead_of_iterating_source_history(tmp_path):
    runtime, grid, _, discoveries, _ = runtime_for(tmp_path)
    with runtime.repair_discovery_session():

        class Index(dict):
            def values(self):
                pytest.fail("chunk audit iterated all source windows")

            def __iter__(self):
                pytest.fail("chunk audit iterated all source windows")

        runtime._repair_discovery["index"] = Index(runtime._repair_discovery["index"])
        report(runtime, grid)
        with runtime.repair_discovery_session() as refs:
            assert refs == SNAPSHOTS
            report(runtime, grid)
    assert len(discoveries) == 1


@pytest.mark.parametrize("name", ["meta.lineage_edges", "meta.pipeline_runs"])
def test_publication_table_missing_at_pin_is_pending(tmp_path, name):
    from pyiceberg.exceptions import NoSuchTableError

    runtime, grid, tables, _, _ = runtime_for(tmp_path)

    def load(identifier):
        key = ".".join(identifier)
        if key == name:
            raise NoSuchTableError("not created")
        return tables[key]

    runtime.table_store.catalog.load_table = load
    with runtime.repair_discovery_session() as refs:
        document = report(runtime, grid)
    assert refs[name] is None
    assert document["payload"]["items"][0]["action"] == "reparse_raw"
    assert document["payload"]["items"][0]["publication_complete"] is False


def test_batch_enrichment_filters_full_logical_identity_before_raw_and_evidence(tmp_path):
    from copy import copy

    runtime, grid, _, _, _ = runtime_for(tmp_path)
    chosen = runtime.inventory.available_objects("gsmap")[0]
    selection = json.loads(chosen.selection_json)
    selection["cell_indices"] = [0]
    chosen.selection_json = json.dumps(selection)
    unrelated = copy(chosen)
    unrelated.object_id = "a-corrupt-unselected-product"
    unrelated.product = "unselected"
    del selection["cell_indices"]
    unrelated.selection_json = json.dumps(selection)
    runtime.inventory.available_objects = lambda *args, **kwargs: (unrelated, chosen)
    reads, cache_rows = [], []
    runtime._coverage_evidence = lambda ids: (reads.append(ids) or ([], {}))
    runtime._provider_cache_evidence = lambda rows, *_: (cache_rows.extend(rows) or {})
    logical = dict(selection, source_id="gsmap", source_version="v1", product="gauge")
    result = runtime.coverage_repair_report(
        start=START, end=START + timedelta(hours=1), limit=1, grid=grid,
        eligible_windows=[["hourly", START.isoformat(), (START + timedelta(hours=1)).isoformat()]],
        candidate_object_ids=["old"], eligible_logical_identities=[logical], enrichment_limit=1,
    )
    assert reads == [("old",)]
    assert [row.object_id for row in cache_rows] == ["old"]
    assert [item["product"] for item in result["payload"]["items"]] == ["gauge"]
