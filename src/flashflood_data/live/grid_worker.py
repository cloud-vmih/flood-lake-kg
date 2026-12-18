"""Read Raw grid receipts and compute provisional weather by basin."""

import json
import logging
from datetime import UTC, datetime
from time import monotonic

from pyiceberg.expressions import And, EqualTo, In, IsNull

from flashflood_data.live.grid_cache import publish_grid
from flashflood_data.live.grid_receipts import load_receipt
from flashflood_data.live.grid_values import basin_values, hourly_cells
from flashflood_data.live.state import PROVISIONAL_TOPIC
from flashflood_data.pipelines.silver_weather.config import load_weather_aggregation_config
from flashflood_data.shared.basin_scope import assessment_scope_id

_LOG = logging.getLogger(__name__)


class GridWorker:
    def __init__(self, runtime, trial=None):
        self.runtime = runtime
        self.trial = trial
        self.config = load_weather_aggregation_config(
            runtime.root / "config/pipelines/silver/weather_aggregation.yaml"
        )
        self.weights = None
        self.refresh_after = 0.0

    def load_weights(self, grid):
        identity = grid.source_grid_version, grid.scope_id
        if self.weights is not None and self.weights[0] == identity and monotonic() < self.refresh_after:
            return self.weights
        catalog = self.runtime.table_store.catalog
        basins = catalog.load_table(("silver", "dim_basin")).scan(
            row_filter=IsNull("valid_to"), selected_fields=("basin_id", "basin_version"),
        ).to_arrow().to_pylist()
        versions = {row["basin_version"] for row in basins}
        if len(versions) != 1:
            raise ValueError("Live grid requires one current basin version")
        version = versions.pop()
        weights = {str(row["basin_id"]): {} for row in basins}
        table = catalog.load_table(("silver", "grid_basin_weight"))
        snapshot = table.current_snapshot()
        if snapshot:
            mapping = grid.cell_index_by_grid_id
            rows = table.scan(
                snapshot_id=snapshot.snapshot_id,
                row_filter=And(
                    EqualTo("source_id", self.runtime.config.source_id),
                    EqualTo("source_grid_version", grid.source_grid_version),
                    EqualTo("basin_version", version),
                    EqualTo("geometry_processing_version", self.config.geometry_processing_version),
                    In("source_grid_id", tuple(mapping)),
                ),
                selected_fields=("basin_id", "source_grid_id", "weight_by_basin"),
            ).to_arrow().to_pylist()
            for row in rows:
                basin = str(row["basin_id"])
                if basin in weights:
                    weights[basin][mapping[row["source_grid_id"]]] = row["weight_by_basin"]
        self.refresh_after = monotonic() + 120
        self.weights = (identity, version, None if snapshot is None else str(snapshot.snapshot_id), weights)
        return self.weights

    def process(self, event, redis, producer):
        receipt = load_receipt(self.runtime, event["receipt_uri"])
        if receipt.event() != event:
            raise ValueError("Kafka grid event differs from its durable receipt")
        row = receipt.row
        grid = self.runtime.read_source_grid()
        selection = json.loads(row.selection_json)
        if (event["scope_id"], selection["source_grid_version"], selection.get("cell_selection_digest")) != (
            grid.scope_id, grid.source_grid_version, grid.cell_selection_digest,
        ):
            raise ValueError("grid receipt does not match the current grid or AOI")
        _, version, weight_snapshot, weights = self.load_weights(grid)
        evaluation = self.runtime.bronze_service().evaluate_live_object(
            row, cell_indices=grid.cell_index_by_grid_id.values(),
            run_id=receipt.event_id, parser_version=self.runtime.config.parser_version,
        )
        if evaluation.disposition == "block_object":
            return "REJECTED"
        windows = [
            {
                "window_start": item["window_start"].isoformat(),
                "window_end": item["window_end"].isoformat(),
                "variable": item["variable"],
                "basins": basin_values(item, weights, self.config.min_valid_coverage_fraction),
            }
            for item in hourly_cells(evaluation.accepted_rows)
        ]
        if not windows:
            return "NO_DATA"
        scope = assessment_scope_id(version, weights)
        document = {
            "event_id": receipt.event_id, "status": "PROVISIONAL", "scope_id": scope,
            "weather_scope_id": grid.scope_id, "source": receipt.source_key,
            "product": row.product, "object_id": row.object_id, "sha256": row.checksum,
            "basin_version": version, "source_grid_version": grid.source_grid_version,
            "weight_snapshot_id": weight_snapshot, "model_run_time": row.model_run_time,
            "available_at": row.available_at or row.retrieved_at.isoformat(),
            "detected_at": event.get("detected_at"),
            "generated_at": datetime.now(UTC).isoformat(), "windows": windows,
        }
        status = publish_grid(redis, document)
        if status in {"LATEST", "HISTORICAL", "REPLAY"}:
            producer.send(PROVISIONAL_TOPIC, key=f"{scope}/{receipt.source_key}".encode(), value=json.dumps({
                "event_type": PROVISIONAL_TOPIC, "kind": "grid", "scope_id": scope,
                "source": receipt.source_key, "event_id": receipt.event_id,
            }).encode()).get(timeout=15)
        if self.trial is not None:
            started = monotonic()
            try:
                trial_status = self.trial.process(redis, document)
            except (KeyError, TypeError, ValueError):
                _LOG.exception("Live threshold rejected event=%s", receipt.event_id)
            else:
                _LOG.info("Live threshold event=%s status=%s seconds=%.2f",
                          receipt.event_id, trial_status, monotonic() - started)
        return status
