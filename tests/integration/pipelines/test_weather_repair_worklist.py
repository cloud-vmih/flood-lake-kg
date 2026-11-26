"""Exercise coordinator discovery against real local Iceberg inventory snapshots."""

import json
import time
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pyarrow as pa
import pytest
from pyiceberg.catalog.sql import SqlCatalog

from flashflood_data.pipelines.weather_ingest.config import load_weather_config
from flashflood_data.pipelines.weather_ingest.repair_campaign import RepairCampaign
from flashflood_data.pipelines.weather_ingest.runtime import WeatherRuntime
from flashflood_data.storage.iceberg import SourceObjectInventory
from tests.unit.pipelines.weather_ingest.test_coverage_repair import grid
from tests.unit.storage.test_iceberg_source_objects import _row


@pytest.mark.parametrize("config_name", ["gsmap_standard.yaml", "gsmap_now.yaml"])
def test_real_iceberg_inventory_can_prepare_and_resume_worklist(tmp_path, config_name):
    catalog = SqlCatalog(
        "worklist", uri="sqlite:///:memory:", warehouse=(tmp_path / "warehouse").as_uri()
    )
    inventory = SourceObjectInventory(catalog)
    registration = grid()
    config = load_weather_config("config/pipelines/weather/" + config_name)
    start = datetime(2020, 1, 1, tzinfo=UTC)
    rows = []
    for hour in range(3):
        lower = start + timedelta(minutes=hour * config.streams[0].step_minutes)
        row = _row(f"input-{hour}").model_copy(
            update={
                "source_id": config.source_id,
                "source_version": config.source_version,
                "source_type": "dynamic",
                "product": config.streams[0].product,
                "valid_time": lower.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "selection_json": json.dumps(
                    {
                        "stream_id": config.streams[0].stream_id,
                        "window_start": lower.isoformat(),
                        "window_end": (lower + timedelta(hours=1)).isoformat(),
                        "spatial_scope_id": registration.scope_id,
                        "source_grid_version": registration.source_grid_version,
                        "cell_indices": [0, 1],
                        "variables": ["precipitation"],
                        "options": {},
                    }
                ),
            }
        )
        rows.append(row)
    inventory.register_many(rows)

    def forbidden(*args, **kwargs):
        raise AssertionError("metadata preparation touched payload")

    runtime = WeatherRuntime(
        root=tmp_path,
        config=config,
        settings=SimpleNamespace(staging_root=tmp_path / "staging"),
        inventory=inventory,
        table_store=SimpleNamespace(catalog=catalog),
        meta=SimpleNamespace(),
        object_store=SimpleNamespace(download=forbidden, exists=forbidden),
    )
    runtime.read_source_grid = lambda: registration

    def cache(*args):
        if getattr(runtime, "_repair_discovery", None) is not None:
            forbidden()
        return {}

    runtime._provider_cache_evidence = cache
    campaign = RepairCampaign(runtime)
    first = campaign.start_repair_campaign(
        start=start, end=start + timedelta(hours=3), limit=1, strategy="worklist-v1"
    )
    assert first["status"] == "active"
    state = campaign._read()
    assert state["pending_items"] == 3
    plan_path = campaign._path(state["campaign_id"], 0)
    before = plan_path.read_bytes()
    resumed = RepairCampaign(runtime).start_repair_campaign(
        start=start, end=start + timedelta(hours=3), limit=1
    )
    assert resumed["trigger_run_id"] == first["trigger_run_id"]
    assert plan_path.read_bytes() == before
    assert campaign._read()["next_item_offset"] == 0

    # Three real Iceberg publication batches, followed by full reconciliation.
    timings = []
    for hour in range(3):
        state = campaign._read()
        sequence = state["sequence"]
        row = rows[hour]
        lower = start + timedelta(minutes=hour * config.streams[0].step_minutes)
        records = {
            "bronze.weather_raster_slice": [
                {
                    "object_id": row.object_id,
                    "slice_id": row.object_id,
                    "variable": "precipitation",
                    "valid_time": lower + timedelta(hours=1),
                    "cell_indices": [0, 1],
                    "source_grid_version": registration.source_grid_version,
                    "parser_version": config.parser_version,
                    "spatial_scope_id": registration.scope_id,
                    "window_start": lower,
                    "window_end": lower + timedelta(hours=1),
                    "source_revision": config.source_version,
                }
            ],
            "meta.lineage_edges": [
                {
                    "input_object_id": row.object_id,
                    "input_kind": "raw_object",
                    "pipeline_run_id": row.object_id,
                    "mapping_version": config.parser_version,
                    "output_table": "flood_lakehouse.bronze.weather_raster_slice",
                }
            ],
            "meta.pipeline_runs": [
                {
                    "pipeline_run_id": row.object_id,
                    "status": "succeeded",
                    "published_at": start,
                }
            ],
        }
        for name, records_for_table in records.items():
            arrow = pa.Table.from_pylist(records_for_table)
            if not catalog.table_exists(tuple(name.split("."))):
                catalog.create_namespace_if_not_exists((name.split(".")[0],))
                catalog.create_table(tuple(name.split(".")), schema=arrow.schema)
            catalog.load_table(tuple(name.split("."))).append(arrow)
        begin = time.perf_counter()
        result = campaign.continue_repair_campaign(
            {"campaign_id": state["campaign_id"], "batch_sequence": sequence}, run_id=f"run-{hour}"
        )
        timings.append(time.perf_counter() - begin)
        assert (
            campaign.continue_repair_campaign(
                {"campaign_id": state["campaign_id"], "batch_sequence": sequence},
                run_id=f"replay-{hour}",
            )
            == result
        )
    assert result["status"] == "completed"
    assert campaign._read()["status"] == "completed"
    receipts = list(
        (campaign.root / state["campaign_id"] / "worklist-v1" / "receipts").glob("*.json")
    )
    assert len(receipts) == 3
    print("local_iceberg_worklist_batch_seconds=" + json.dumps(timings))
