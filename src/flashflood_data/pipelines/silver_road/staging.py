"""Immutable Parquet stage outputs shared by independent Spark applications."""

from __future__ import annotations

import hashlib
import re
from dataclasses import asdict
from pathlib import Path
from uuid import uuid4

from flashflood_data.pipelines.silver_road.pipeline import INPUTS, digest
from flashflood_data.shared.spark.models import PinnedSnapshot, PublishedSnapshot

CHECKPOINT_ROOT = Path("/opt/flashflood/spark-checkpoints")
QUARANTINE = "quarantine.rejected_rows"
DATASETS = {"normalize": ("accepted", "rejected"), "graph": ("nodes", "edges"), "publish": ()}


def _directory(root, signature, stage, name, relative):
    prefix = f"silver-road/{signature}/{stage}"
    if not re.fullmatch(f"{prefix}/[0-9a-f]{{32}}/{name}", relative):
        raise ValueError("Road staging receipt has an invalid path")
    result = (root / relative).resolve()
    if not result.is_relative_to(root.resolve()):
        raise ValueError("Road staging receipt escapes the checkpoint root")
    return result


def _checksum(directory):
    files = sorted(directory.glob("part-*.parquet"))
    if not (directory / "_SUCCESS").is_file() or not files:
        raise FileNotFoundError(f"Road stage output is incomplete: {directory}")
    checksums = []
    for file in files:
        hasher = hashlib.sha256()
        with file.open("rb") as stream:
            for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                hasher.update(chunk)
        checksums.append((file.name, hasher.hexdigest()))
    return digest(checksums)


def write_dataset(frame, root, signature, stage, name):
    relative = f"silver-road/{signature}/{stage}/{uuid4().hex}/{name}"
    directory = _directory(root, signature, stage, name, relative)
    frame.write.mode("errorifexists").parquet(directory.as_uri())
    saved = frame.sparkSession.read.parquet(directory.as_uri())
    return {
        "path": relative,
        "checksum": _checksum(directory),
        "schema_hash": digest(saved.schema.simpleString()),
        "row_count": saved.count(),
    }


def check_dataset(root, signature, stage, name, receipt):
    directory = _directory(root, signature, stage, name, receipt["path"])
    if _checksum(directory) != receipt["checksum"]:
        raise ValueError("Road staging data checksum mismatch")
    return directory


def read_dataset(spark, root, signature, stage, name, receipt):
    directory = check_dataset(root, signature, stage, name, receipt)
    frame = spark.read.parquet(directory.as_uri())
    if digest(frame.schema.simpleString()) != receipt["schema_hash"]:
        raise ValueError("Road staging schema mismatch")
    return frame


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
    if set(document["datasets"]) != set(DATASETS[stage]):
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
