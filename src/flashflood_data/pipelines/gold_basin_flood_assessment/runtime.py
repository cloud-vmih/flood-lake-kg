"""Pin audited Silver tables, orchestrate Spark and publish Gold assessment sets."""

import hashlib
import json
import os
from datetime import datetime
from pathlib import Path

import pyarrow.parquet as pq
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.expressions import And, EqualTo, GreaterThanOrEqual, In, IsNull, LessThanOrEqual, Or

from flashflood_data.core.lakehouse import LakehouseSettings
from flashflood_data.core.paths import ProjectPaths
from flashflood_data.pipelines.gold_basin_flood_assessment.config import (
    CONFIG_PATH,
    QUALITY_PATH,
    load_config,
)
from flashflood_data.pipelines.gold_basin_flood_assessment.inputs import (
    eligible_moisture_rows,
    operational_sources,
    operational_weather_rows,
)
from flashflood_data.pipelines.gold_basin_flood_assessment.models import (
    BASIN,
    CURVE_NUMBER,
    HOUR,
    INPUTS,
    JOB,
    OUTPUT,
    REFERENCE,
    REFERENCE_JOB,
    STAGING_NAMESPACE,
    WARMUP_HOURS,
    WEATHER,
    AssessmentRequest,
    assessment_scope_id,
    canonical,
    digest,
    live_targets,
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
    expected_pins = {*INPUTS, REFERENCE} if plan.get("reference_set_id") else set(INPUTS)
    if set(plan["pins"]) != expected_pins:
        raise ValueError("Gold build requires the audited Silver and selected reference inputs")
    return BuildSignature.create(
        snapshots=inputs,
        config_hash=digest(
            {
                "config_hash": plan["config_hash"],
                "request": plan["request"],
                "basin_ids": plan["basin_ids"],
                "basin_version": plan["basin_version"],
                "cn_build_version": plan["cn_build_version"],
                **({"reference_set_id": plan["reference_set_id"],
                    "reference_end": plan["reference_end"],
                    "reference_published_at": plan["reference_published_at"]}
                   if REFERENCE in expected_pins else {}),
                **(
                    {"live_input_receipt": plan["live_input_receipt"]}
                    if "live_input_receipt" in plan else {}
                ),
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
    def _table(self, name):
        return self.catalog.load_table(tuple(name.split(".")))

    def _audited_snapshots(self, name, *, job=None, as_of_time=None):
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
            if (
                row["published_at"] is None
                or (as_of_time is not None and row["published_at"] > as_of_time)
                or snapshot_id not in valid_refs[row["pipeline_run_id"]]
            ):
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
                        "published_at": row["published_at"].isoformat(),
                    },
                )
            )
        candidates.sort(key=lambda row: row[:3], reverse=True)
        return [(snapshot_id, metadata) for _, _, snapshot_id, metadata in candidates]

    def _basins(self, request, as_of_time):
        table = self._table(BASIN)
        for snapshot_id, metadata in self._audited_snapshots(
            BASIN, job="silver_basin_topology", as_of_time=as_of_time,
        ):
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
            selected = sorted(request.basin_ids or ids)
            return snapshot_id, version, selected, selected == ids
        raise ValueError("no retained audited L12 basin snapshot matches the Gold request")

    def _curve_number(self, request, basin_version, as_of_time):
        table = self._table(CURVE_NUMBER)
        for snapshot_id, metadata in self._audited_snapshots(
            CURVE_NUMBER, job="silver_basin_curve_number", as_of_time=as_of_time,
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

    def _reference(self, request, basin_version, as_of):
        reference_set = request.reference_set_id or self.config.reference_set_id(request.run_mode)
        if reference_set is None:
            return None, {}
        try:
            refs = self._audited_snapshots(
                REFERENCE, job=REFERENCE_JOB, as_of_time=as_of or request.as_of_time,
            )
        except NoSuchTableError:
            refs = []
        for snapshot, metadata in refs:
            if (metadata.get("reference_set_id") != reference_set
                    or metadata.get("basin_version") != basin_version
                    or metadata.get("run_mode") != request.run_mode):
                continue
            if (
                metadata.get("rain_source_policy_id") != f"gold-rain-{request.run_mode}-v1"
                or metadata.get("minimum_weather_coverage") != self.config.minimum_weather_coverage
                or metadata.get("allow_pdir_now_fallback") != self.config.allow_pdir_now_fallback
                or (request.run_mode == "retrospective" and
                    metadata.get("allow_era5_precipitation_fallback") !=
                    self.config.allow_era5_precipitation_fallback)
            ):
                raise ValueError("Gold reference uses a different rainfall source or coverage policy")
            end = datetime.fromisoformat(metadata["reference_end"])
            if end > request.start - max(self.config.window_hours) * HOUR:
                raise ValueError("Gold reference period overlaps the assessment rainfall window")
            return snapshot, {
                "reference_set_id": reference_set,
                "reference_end": end.isoformat(),
                "reference_published_at": metadata["published_at"],
            }
        raise ValueError("No compatible audited Gold reference set matches the request")

    def plan(self, request: AssessmentRequest):
        if request.start - request.warmup_start < self.config.dry_gap_hours * HOUR:
            raise ValueError("warm-up must include at least the configured dry-gap duration")
        if request.start - request.warmup_start < max(self.config.window_hours) * HOUR:
            raise ValueError("warm-up must include the longest rainfall window")
        as_of_time = request.as_of_time if request.run_mode == "operational" else None
        basin_snapshot, basin_version, basin_ids, is_full_scope = self._basins(request, as_of_time)
        cn_snapshot, cn_version = self._curve_number(request, basin_version, as_of_time)
        weather = next(
            (
                sid
                for sid, _ in self._audited_snapshots(WEATHER, as_of_time=as_of_time)
                if request.weather_snapshot_id in {None, sid}
            ),
            None,
        )
        if weather is None:
            raise ValueError("no matching audited Silver Weather snapshot is retained")
        reference, metadata = self._reference(request, basin_version, as_of_time)
        pins = {BASIN: basin_snapshot, CURVE_NUMBER: cn_snapshot, WEATHER: weather}
        if reference is not None:
            pins[REFERENCE] = reference
        return self._with_request({
            "basin_version": basin_version,
            "basin_ids": basin_ids,
            "scope_id": assessment_scope_id(basin_version, basin_ids),
            "is_full_scope": is_full_scope,
            "cn_build_version": cn_version,
            "pins": pins,
            **metadata,
        }, request)

    def _with_request(self, inputs, request):
        config = self.config.for_assessment(request.run_mode)
        config_hash = digest([config, self.policy.policy_id])
        plan = {
            **inputs,
            "request": request.model_dump(mode="json"),
            "config": config,
            "config_hash": config_hash,
            "configuration_id": f"{config['algorithm_version']}-{config_hash[:16]}",
        }
        return {**plan, "build_signature": _signature(plan, self.policy.policy_id)}

    def plan_live(self, as_of_time, changes=None):
        allow_fallback = self.config.allow_pdir_now_fallback
        targets = live_targets(as_of_time, changes, allow_pdir_now_fallback=allow_fallback)
        if not targets:
            return []
        scope = AssessmentRequest(
            start=targets[0], end=targets[-1] + HOUR,
            as_of_time=as_of_time, run_mode="operational",
        )
        plan = self.plan(scope)
        use_moisture = self.config.moisture_enabled and REFERENCE in plan["pins"]
        moisture_age = self.config.moisture_max_age_hours * HOUR
        sources = operational_sources(allow_fallback)
        rows = self._table(WEATHER).scan(
            snapshot_id=plan["pins"][WEATHER],
            row_filter=And(
                EqualTo("basin_version", plan["basin_version"]),
                In("basin_id", plan["basin_ids"]),
                In("source_id", {source[0] for source in sources}),
                Or(
                    And(GreaterThanOrEqual("window_start", scope.warmup_start),
                        LessThanOrEqual("window_end", targets[-1])),
                    And(EqualTo("variable", "soil_moisture"),
                        GreaterThanOrEqual("valid_time", scope.warmup_start - moisture_age),
                        LessThanOrEqual("valid_time", targets[-1])),
                ) if use_moisture else And(
                    GreaterThanOrEqual("window_start", scope.warmup_start),
                    LessThanOrEqual("window_end", targets[-1]),
                ),
                LessThanOrEqual("available_at", scope.as_of_time),
            ),
        ).to_arrow().to_pylist()
        selected = operational_weather_rows(
            rows, warmup_start=scope.warmup_start, end=scope.end,
            as_of_time=scope.as_of_time,
            min_valid_coverage_fraction=self.config.minimum_weather_coverage,
            allow_pdir_now_fallback=allow_fallback,
        )
        if use_moisture:
            selected.extend(eligible_moisture_rows(
                rows, start=scope.warmup_start - moisture_age, end=scope.end,
                as_of_time=scope.as_of_time, minimum_coverage=self.config.minimum_weather_coverage,
            ))
        evidence = [
            (row["valid_time"] if row["variable"] == "soil_moisture" else row["window_start"],
             row["valid_time"] if row["variable"] == "soil_moisture" else row["window_end"], {
                field: value.isoformat() if hasattr(value, "isoformat") else value
                for field, value in row.items()
            })
            for row in selected
        ]
        evidence.sort(key=lambda item: (item[0], item[1], canonical(item[2])))
        history = AssessmentPublisher(self.catalog, self.policy).live_receipts(
            plan, targets, scope.as_of_time,
        )
        live = []
        for target in targets:
            warmup_start = target - WARMUP_HOURS * HOUR
            receipt = digest([
                target.isoformat(), plan["configuration_id"], plan["basin_ids"],
                plan["pins"][BASIN], plan["pins"][CURVE_NUMBER],
                plan.get("reference_set_id"), plan["pins"].get(REFERENCE),
                [row for start, end, row in evidence if end <= target and start >= (
                    warmup_start - moisture_age if row["variable"] == "soil_moisture" else warmup_start
                )],
            ])
            if history.get(target) != receipt:
                request = AssessmentRequest(
                    start=target, end=target + HOUR,
                    as_of_time=scope.as_of_time, run_mode="operational",
                )
                live.append(self._with_request({**plan, "live_input_receipt": receipt}, request))
        return live

    def _request(self, plan, stage, previous=None):
        assessment = AssessmentRequest.model_validate(plan["request"])
        expected = self._with_request(plan, assessment)
        if (
            plan["config_hash"] != expected["config_hash"]
            or plan["config"] != expected["config"]
            or plan["configuration_id"] != expected["configuration_id"]
            or plan["build_signature"] != expected["build_signature"]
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

    def _publish_candidates(self, plan, weather, computed):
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
        return (json.loads(payload) for payload in rows)

    def publish(self, plan, weather, computed, *, orchestrator_run_id):
        return self.publish_many(((plan, weather, computed),), orchestrator_run_id=orchestrator_run_id)

    def publish_many(self, staged_plans, *, orchestrator_run_id):
        publications = [(plan, self._publish_candidates(plan, weather, computed))
                        for plan, weather, computed in staged_plans]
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
        return AssessmentPublisher(self.catalog, self.policy).publish_many(
            publications,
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
