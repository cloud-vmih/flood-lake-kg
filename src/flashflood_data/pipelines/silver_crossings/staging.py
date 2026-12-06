"""Spark stage requests and validated receipts for Crossing."""

from __future__ import annotations

import json
import re
from dataclasses import asdict
from functools import partial

from flashflood_data.pipelines.silver_crossings.models import OUTPUT
from flashflood_data.pipelines.silver_crossings.pipeline import (
    JOB_NAME,
    CrossingsBuildPlan,
    canonical,
    digest,
)
from flashflood_data.shared.spark import parquet_staging
from flashflood_data.shared.spark.models import PublishedSnapshot, SparkApplicationRequest

QUARANTINE = "quarantine.rejected_rows"
CHECKPOINT_ROOT = parquet_staging.CHECKPOINT_ROOT
DATASETS = {
    "detect": ("candidates", "rejected"),
    "validate": ("accepted", "rejected"),
    "publish": (),
}
_PREDECESSOR = {"detect": (), "validate": ("detect",), "publish": ("validate",)}

write_dataset = partial(parquet_staging.write_dataset, namespace="silver-crossings")
check_dataset = partial(parquet_staging.check_dataset, namespace="silver-crossings")
read_dataset = partial(parquet_staging.read_dataset, namespace="silver-crossings")


def _identity(plan, stage):
    token = digest((plan.build_signature, stage))
    return f"silver-crossings-{stage}-{token[:20]}"


def receipt_uri(plan, stage):
    return f"s3://staging/silver/{JOB_NAME}/{_identity(plan, stage)}/result.json"


def stage_request(plan, stage, dependencies=()):
    if (
        stage not in _PREDECESSOR
        or tuple(d.get("stage") for d in dependencies) != _PREDECESSOR[stage]
    ):
        raise ValueError("Unexpected Crossing task or stage dependency")
    for dependency in dependencies:
        validate_receipt(dependency, plan, dependency["stage"])
    app_id = _identity(plan, stage)
    return SparkApplicationRequest(
        application_id=app_id,
        pipeline_run_id=plan.pipeline_run_id,
        pipeline=JOB_NAME,
        entrypoint="flashflood_data.pipelines.silver_crossings.spark_job",
        snapshots=plan.bundle.snapshots,
        build_signature=plan.build_signature,
        output_manifest_uri=receipt_uri(plan, stage),
        arguments=(
            canonical({"plan": plan.to_document(), "stage": stage, "dependencies": dependencies}),
        ),
    )


def parse_stage_request(request):
    if len(request.arguments) != 1:
        raise ValueError("Crossing requires a single stage argument")
    document = json.loads(request.arguments[0])
    plan = CrossingsBuildPlan.from_document(document["plan"])
    stage = document["stage"]
    dependencies = document["dependencies"]
    if stage_request(plan, stage, dependencies) != request:
        raise ValueError("Crossing request identity mismatch")
    return plan, stage, dependencies


def validate_receipt(document, plan, stage):
    expected = {
        "application_id": _identity(plan, stage),
        "pipeline_run_id": plan.pipeline_run_id,
        "build_signature": plan.build_signature,
        "input_snapshots": [asdict(pin) for pin in plan.bundle.snapshots],
        "stage": stage,
    }
    if any(document.get(key) != value for key, value in expected.items()):
        raise ValueError("Crossing receipt identity mismatch")
    if set(document["datasets"]) != set(DATASETS[stage]):
        raise ValueError("Crossing receipt has unexpected datasets")
    for dataset in document["datasets"].values():
        if (
            type(dataset.get("row_count")) is not int
            or dataset["row_count"] < 0
            or not isinstance(dataset.get("path"), str)
            or any(
                not re.fullmatch(r"[0-9a-f]{64}", dataset.get(field, ""))
                for field in ("checksum", "schema_hash")
            )
        ):
            raise ValueError("Crossing receipt has invalid staged dataset metadata")
    outputs = tuple(PublishedSnapshot(**row) for row in document["outputs"])
    names = {out.table for out in outputs}
    outcome = document["outcome"]
    valid = {
        "detect": {"detected"},
        "validate": {"validated", "blocked", "no_crossings"},
        "publish": {"published", "blocked", "no_crossings"},
    }
    if outcome not in valid[stage] or document["status"] != (
        "failed" if stage == "publish" and outcome == "blocked" else "succeeded"
    ):
        raise ValueError("Crossing receipt has invalid outcome")
    if stage == "validate":
        has_accepted = document["datasets"]["accepted"]["row_count"] > 0
        has_rejected = document["datasets"]["rejected"]["row_count"] > 0
        if has_accepted != (outcome == "validated") or (outcome == "no_crossings" and has_rejected):
            raise ValueError("Crossing validation outcome disagrees with staged counts")
    required = {OUTPUT} if outcome == "published" else set()
    if stage == "publish" and document.get("metrics", {}).get("rejected_rows", 0):
        required.add(QUARANTINE)
    if required != names or len(outputs) != len(names):
        raise ValueError("Crossing receipt has unexpected snapshots")
    if bool(document["quality_rows"]) != (stage != "detect"):
        raise ValueError("Crossing receipt has invalid quality evidence")
    return outputs
