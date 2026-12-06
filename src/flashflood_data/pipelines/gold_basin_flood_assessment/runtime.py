"""Pin audited Silver tables, orchestrate Spark and publish Gold assessment sets."""

import hashlib
import json
import os
from pathlib import Path

import pyarrow.parquet as pq
from pyiceberg.expressions import And, EqualTo, In, IsNull

from flashflood_data.core.lakehouse import LakehouseSettings
from flashflood_data.core.paths import ProjectPaths
from flashflood_data.pipelines.gold_basin_flood_assessment.config import (
    CONFIG_PATH,
    QUALITY_PATH,
    load_config,
)
from flashflood_data.pipelines.gold_basin_flood_assessment.models import (
    BASIN,
    CURVE_NUMBER,
    HOUR,
    INPUTS,
    JOB,
    OUTPUT,
    STAGING_NAMESPACE,
    WEATHER,
    AssessmentRequest,
    canonical,
    digest,
)
from flashflood_data.pipelines.gold_basin_flood_assessment.publish import AssessmentPublisher
from flashflood_data.shared.metadata.registry import load_dataset_registry
from flashflood_data.shared.quality import load_quality_policy
from flashflood_data.shared.spark.manifest import manifest_key
from flashflood_data.shared.spark.models import (
    BuildSignature,
    PinnedSnapshot,
    SparkApplicationRequest,
)
from flashflood_data.shared.spark.parquet_staging import check_dataset
from flashflood_data.shared.spark.submit import SparkGatewaySubmitter
from flashflood_data.storage.iceberg import load_polaris_catalog, require_snapshot
from flashflood_data.storage.object_store import PyArrowS3ObjectStore

STAGE_WEATHER = "stage_weather_windows"
STAGE_COMPUTE = "compute_assessment"
_DATASETS = {STAGE_WEATHER: {"basins", "weather"}, STAGE_COMPUTE: {"assessments"}}
_SUCCESS = ("succeeded", "succeeded_with_warning")


def _signature(plan, policy_id):
    inputs = tuple(PinnedSnapshot(name, snapshot) for name, snapshot in plan["pins"].items())
    if set(plan["pins"]) != set(INPUTS):
        raise ValueError("Gold build requires all three audited Silver inputs")
    return BuildSignature.create(
        snapshots=inputs,
        config_hash=digest(
            {
                "config_hash": plan["config_hash"],
                "request": plan["request"],
                "basin_ids": plan["basin_ids"],
                "basin_version": plan["basin_version"],
                "cn_build_version": plan["cn_build_version"],
            }
        ),
        policy_id=policy_id,
        algorithm_version=plan["config"]["algorithm_version"],
        contract_version=plan["config"]["contract_version"],
    ).value


class AssessmentRuntime:
    def __init__(self, *, root, catalog, object_store, submitter, checkpoint_root):
        self.root = root
        self.catalog = catalog
        self.store = object_store
        self.submitter = submitter
        self.checkpoint_root = checkpoint_root
        self.config = load_config(root / CONFIG_PATH)
        self.policy = load_quality_policy(root / QUALITY_PATH)
        if self.policy.layer != "gold" or self.policy.policy_name != self.config.policy_id:
            raise ValueError("Gold assessment configuration and DQ policy do not match")
        self.config_hash = digest([self.config.model_dump(mode="json"), self.policy.policy_id])

    def _table(self, name):
        return self.catalog.load_table(tuple(name.split(".")))

    def _audited_snapshots(self, name, *, job=None):
        table = self._table(name)
        references = (
            self._table("meta.table_snapshot_ref")
            .scan(
                row_filter=And(EqualTo("table_name", name), EqualTo("role", "output")),
                selected_fields=("pipeline_run_id", "iceberg_snapshot_id"),
            )
            .to_arrow()
            .to_pylist()
        )
        valid_refs = {}
        for row in references:
            snapshot = table.snapshot_by_id(row["iceberg_snapshot_id"])
            if snapshot is not None:
                valid_refs.setdefault(row["pipeline_run_id"], set()).add(snapshot.snapshot_id)
        if not valid_refs:
            return []
        condition = And(In("pipeline_run_id", valid_refs), In("status", _SUCCESS))
        if job:
            condition = And(condition, EqualTo("job_name", job))
        runs = (
            self._table("meta.pipeline_runs")
            .scan(
                row_filter=condition,
                selected_fields=("pipeline_run_id", "metrics_json", "published_at"),
            )
            .to_arrow()
            .to_pylist()
        )
        candidates = []
        for row in runs:
            metrics = json.loads(row["metrics_json"] or "{}")
            snapshot_id = metrics.get("output_snapshots", {}).get(name)
            if row["published_at"] is None or snapshot_id not in valid_refs[row["pipeline_run_id"]]:
                continue
            snap = table.snapshot_by_id(snapshot_id)
            candidates.append(
                (
                    snap.sequence_number or 0,
                    row["published_at"],
                    snap.snapshot_id,
                    {
                        **metrics.get("build_metadata", {}),
                        "build_signature": metrics.get("build_signature"),
                    },
                )
            )
        candidates.sort(key=lambda row: row[:3], reverse=True)
        return [(snapshot_id, metadata) for _, _, snapshot_id, metadata in candidates]

    def _basins(self, request):
        table = self._table(BASIN)
        for snapshot_id, metadata in self._audited_snapshots(BASIN, job="silver_basin_topology"):
            signature = metadata.get("build_signature")
            if not isinstance(signature, str) or len(signature) < 16:
                continue
            # Topology publishes versioned rows and can retain several active versions.
            version = f"basin-{signature[:16]}"
            if request.basin_version and request.basin_version != version:
                continue
            condition = And(
                EqualTo("hydrobasins_level", 12),
                In("quality_status", ("passed", "warning")),
                EqualTo("basin_version", version),
            )
            if request.basin_version is None:
                condition = And(condition, IsNull("valid_to"))
            rows = (
                table.scan(
                    snapshot_id=snapshot_id,
                    row_filter=condition,
                    selected_fields=("basin_id", "basin_version"),
                )
                .to_arrow()
                .to_pylist()
            )
            if not rows:
                continue
            ids = sorted({item["basin_id"] for item in rows})
            if len(ids) != len(rows):
                raise ValueError("Gold assessment requires unique basin IDs in the audited version")
            if request.basin_ids is not None and not set(request.basin_ids) <= set(ids):
                raise ValueError(
                    "requested basin IDs are absent from the selected L12 basin version"
                )
            return snapshot_id, version, sorted(request.basin_ids or ids)
        raise ValueError("no retained audited L12 basin snapshot matches the Gold request")

    def _curve_number(self, request, basin_version):
        table = self._table(CURVE_NUMBER)
        for snapshot_id, metadata in self._audited_snapshots(
            CURVE_NUMBER, job="silver_basin_curve_number"
        ):
            version = metadata.get("cn_build_version")
            if not version or (
                version != request.cn_build_version
                if request.cn_build_version
                else metadata.get("scope") != "study_area"
            ):
                continue
            if (
                table.scan(
                    snapshot_id=snapshot_id,
                    row_filter=And(
                        EqualTo("basin_version", basin_version),
                        EqualTo("cn_build_version", version),
                    ),
                    selected_fields=("basin_id",),
                    limit=1,
                )
                .to_arrow()
                .num_rows
            ):
                return snapshot_id, version
        raise ValueError(
            "no retained audited Curve Number build matches the selected basin version"
        )

    def plan(self, request: AssessmentRequest):
        if request.start - request.warmup_start < self.config.dry_gap_hours * HOUR:
            raise ValueError("warm-up must include at least the configured dry-gap duration")
        basin_snapshot, basin_version, basin_ids = self._basins(request)
        cn_snapshot, cn_version = self._curve_number(request, basin_version)
        weather = next(
            (
                sid
                for sid, _ in self._audited_snapshots(WEATHER)
                if request.weather_snapshot_id in {None, sid}
            ),
            None,
        )
        if weather is None:
            raise ValueError("no matching audited Silver Weather snapshot is retained")
        plan = {
            "request": request.model_dump(mode="json"),
            "basin_version": basin_version,
            "basin_ids": basin_ids,
            "cn_build_version": cn_version,
            "pins": {BASIN: basin_snapshot, CURVE_NUMBER: cn_snapshot, WEATHER: weather},
            "config": self.config.model_dump(mode="json"),
            "config_hash": self.config_hash,
            "configuration_id": f"{self.config.algorithm_version}-{self.config_hash[:16]}",
        }
        return {**plan, "build_signature": _signature(plan, self.policy.policy_id)}

    def _request(self, plan, stage, previous=None):
        if (
            plan["config_hash"] != self.config_hash
            or plan["config"] != self.config.model_dump(mode="json")
            or plan["configuration_id"]
            != f"{self.config.algorithm_version}-{self.config_hash[:16]}"
            or plan["build_signature"] != _signature(plan, self.policy.policy_id)
        ):
            raise ValueError("Gold plan differs from its pinned configuration or inputs")
        for name, snapshot_id in plan["pins"].items():
            require_snapshot(self._table(name), snapshot_id, name)
        signature = plan["build_signature"]
        payload = {**plan, "previous": previous}
        stage_key = stage if previous is None else f"{stage}-{digest(previous)[:16]}"
        return SparkApplicationRequest(
            application_id=f"gold-assessment-{signature[:24]}-{stage_key}",
            pipeline_run_id=f"gold-assessment-build-{signature[:24]}",
            pipeline=JOB,
            entrypoint=f"flashflood_data.pipelines.{JOB}.spark_job",
            snapshots=tuple(
                PinnedSnapshot(name, sid) for name, sid in sorted(plan["pins"].items())
            ),
            build_signature=signature,
            output_manifest_uri=f"s3://staging/gold/{JOB}/{signature}/{stage_key}.json",
            arguments=(stage, canonical(payload)),
        )

    def _receipt(self, request):
        key = manifest_key(request.output_manifest_uri)
        document = json.loads(self.store.read(key))
        stage = request.arguments[0]
        if (
            document.get("stage") != stage
            or document.get("request_checksum")
            != hashlib.sha256(request.to_json().encode()).hexdigest()
            or set(document.get("datasets", {})) != _DATASETS[stage]
        ):
            raise ValueError("Gold Spark receipt differs from its requested stage")
        for name, receipt in document["datasets"].items():
            check_dataset(
                self.checkpoint_root,
                request.build_signature,
                stage,
                name,
                receipt,
                namespace=STAGING_NAMESPACE,
            )
        return document

    def stage(self, plan, stage, *, previous=None):
        if stage == STAGE_COMPUTE and previous != self._receipt(self._request(plan, STAGE_WEATHER)):
            raise ValueError("Gold compute does not refer to the staged weather")
        request = self._request(plan, stage, previous)
        if self.store.exists(manifest_key(request.output_manifest_uri)):
            try:
                return self._receipt(request)
            except FileNotFoundError:
                # A shared checkpoint may have been retired independently of its manifest.
                pass
        result = self.submitter.submit(request)
        if (
            result.status != "succeeded"
            or result.output_manifest_uri != request.output_manifest_uri
        ):
            raise RuntimeError(result.error_code or f"Gold Spark stage failed: {stage}")
        return self._receipt(request)

    def publish(self, plan, weather, computed, *, orchestrator_run_id):
        request = self._request(plan, STAGE_COMPUTE, weather)
        if computed != self._receipt(request):
            raise ValueError("Gold publish does not refer to the computed assessment")
        receipt = computed["datasets"]["assessments"]
        path = check_dataset(
            self.checkpoint_root,
            request.build_signature,
            STAGE_COMPUTE,
            "assessments",
            receipt,
            namespace=STAGING_NAMESPACE,
        )
        rows = pq.read_table(path, columns=["payload_json"])["payload_json"].to_pylist()
        if len(rows) != receipt["row_count"]:
            raise ValueError("Gold assessment checkpoint row count does not match its receipt")
        registry = [
            row
            for row in load_dataset_registry(
                self.root / "config/shared/metadata.yaml",
                catalog_name=self.catalog.name,
            )
            if row["dataset_id"] == f"{self.catalog.name}.{OUTPUT}"
        ]
        if len(registry) != 1:
            raise ValueError("Gold assessment dataset registry is incomplete")
        return AssessmentPublisher(self.catalog, self.policy).publish(
            plan,
            (json.loads(payload) for payload in rows),
            orchestrator_run_id=orchestrator_run_id,
            registry_rows=registry,
        )


def build_runtime(root: Path | None = None):
    paths = ProjectPaths.discover(root)
    settings = LakehouseSettings(_env_file=paths.root / ".env", project_root=paths.root)
    return AssessmentRuntime(
        root=paths.root,
        catalog=load_polaris_catalog(settings),
        object_store=PyArrowS3ObjectStore.from_settings(settings),
        submitter=SparkGatewaySubmitter(
            os.environ.get("FLASHFLOOD_SPARK_GATEWAY_URL", "http://spark-submit-gateway:8090"),
        ),
        checkpoint_root=settings.staging_root / "spark-checkpoints",
    )
