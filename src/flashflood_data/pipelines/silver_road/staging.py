"""Immutable Parquet stage outputs shared by independent Spark applications."""

from __future__ import annotations

from dataclasses import asdict
from functools import partial

from flashflood_data.pipelines.silver_road.pipeline import INPUTS, parse_stage_request
from flashflood_data.shared.spark import parquet_staging
from flashflood_data.shared.spark.models import PinnedSnapshot, PublishedSnapshot

CHECKPOINT_ROOT = parquet_staging.CHECKPOINT_ROOT
QUARANTINE = "quarantine.rejected_rows"
DATASETS = {"normalize": ("accepted", "rejected"), "graph": ("nodes", "edges"), "publish": ()}


write_dataset = partial(parquet_staging.write_dataset, namespace="silver-road")
check_dataset = partial(parquet_staging.check_dataset, namespace="silver-road")
read_dataset = partial(parquet_staging.read_dataset, namespace="silver-road")


def validate_receipt(document, request, stage, outputs):
    identity = {
        "application_id": request.application_id,
        "pipeline_run_id": request.pipeline_run_id,
        "build_signature": request.build_signature,
        "stage": stage,
    }
    if any(document.get(key) != value for key, value in identity.items()):
        raise ValueError("Road stage receipt does not match the request")
    pins = tuple(PinnedSnapshot(**item) for item in document["input_snapshots"])
    # The reuse signature already includes the data pins. Meta can advance due
    # to another pipeline, but the receipt retains the Meta snapshot actually read.
    if (
        len(pins) != len(INPUTS)
        or {pin.table for pin in pins} != set(INPUTS)
        or tuple(pin for pin in pins if pin.table != INPUTS[1])
        != tuple(pin for pin in request.snapshots if pin.table != INPUTS[1])
    ):
        raise ValueError("Road stage receipt has invalid input snapshot evidence")
    if pins != tuple(sorted(pins)) or [asdict(pin) for pin in pins] != document["input_snapshots"]:
        raise ValueError("Road stage receipt has noncanonical input snapshot evidence")
    status = document["status"]
    if status not in {"succeeded", "failed"} or (status == "failed" and stage != "publish"):
        raise ValueError("Road receipt has an invalid stage status")
    expected_datasets = set(DATASETS[stage])
    if stage == "graph" and parse_stage_request(request)[0].routing_aoi_version:
        expected_datasets.add("gateway_nodes")
    if set(document["datasets"]) != expected_datasets:
        raise ValueError("Road receipt lists unexpected datasets")
    published = tuple(PublishedSnapshot(**row) for row in document["outputs"])
    names = [out.table for out in published]
    required = set(outputs if stage == "publish" and status == "succeeded" else ())
    permitted = {QUARANTINE} if stage == "publish" else set()
    if len(names) != len(set(names)) or set(names) - permitted != required:
        raise ValueError("Road receipt lists unexpected Iceberg outputs")
    if stage != "publish" and document["quality_rows"]:
        raise ValueError("Road intermediate receipt contains publish evidence")
    return published
