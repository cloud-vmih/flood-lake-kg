from dataclasses import asdict
from pathlib import Path

import pytest

from flashflood_data.pipelines.silver_crossings.config import load_crossings_config
from flashflood_data.pipelines.silver_crossings.models import INPUTS, OUTPUT, CrossingInputBundle
from flashflood_data.pipelines.silver_crossings.pipeline import CONFIG_PATH, plan_crossings_build
from flashflood_data.pipelines.silver_crossings.staging import (
    DATASETS,
    stage_request,
    validate_receipt,
)
from flashflood_data.shared.spark.models import PinnedSnapshot


def _plan():
    return plan_crossings_build(
        CrossingInputBundle(
            snapshots=tuple(PinnedSnapshot(table, index) for index, table in enumerate(INPUTS, 1)),
            road_version="road-input",
            river_version="river-input",
            basin_version="basin-input",
            road_run_id="road-run",
            river_run_id="river-run",
        ),
        load_crossings_config(Path(CONFIG_PATH)),
        "policy-id",
        "a" * 64,
    )


def _receipt(plan, request, stage, outcome, outputs=()):
    return {
        "application_id": request.application_id,
        "pipeline_run_id": request.pipeline_run_id,
        "build_signature": request.build_signature,
        "input_snapshots": [asdict(pin) for pin in plan.bundle.snapshots],
        "stage": stage,
        "status": "succeeded",
        "outcome": outcome,
        "datasets": {
            name: {"row_count": 0, "path": name, "checksum": "a" * 64, "schema_hash": "b" * 64}
            for name in DATASETS[stage]
        },
        "outputs": list(outputs),
        "quality_rows": [] if stage == "detect" else [{"rule_id": "empty_fixture"}],
    }


def test_receipts_reject_a_foreign_stage_or_changed_snapshot():
    plan = _plan()
    detect = _receipt(plan, stage_request(plan, "detect"), "detect", "detected")
    validate = stage_request(plan, "validate", (detect,))
    assert validate.snapshots == plan.bundle.snapshots
    with pytest.raises(ValueError, match="dependency"):
        stage_request(plan, "publish", (detect,))
    detect["input_snapshots"][-1]["snapshot_id"] = 999
    with pytest.raises(ValueError, match="identity"):
        stage_request(plan, "validate", (detect,))


def test_empty_publication_cannot_claim_an_old_business_snapshot():
    plan = _plan()
    detect = _receipt(plan, stage_request(plan, "detect"), "detect", "detected")
    validate = stage_request(plan, "validate", (detect,))
    empty = _receipt(plan, validate, "validate", "no_crossings")
    publish = stage_request(plan, "publish", (empty,))
    receipt = _receipt(plan, publish, "publish", "no_crossings")
    assert validate_receipt(receipt, plan, "publish") == ()
    receipt["outputs"] = [{"table": OUTPUT, "snapshot_id": 33, "row_count": 1, "file_count": 1}]
    with pytest.raises(ValueError, match="snapshots"):
        validate_receipt(receipt, plan, "publish")
