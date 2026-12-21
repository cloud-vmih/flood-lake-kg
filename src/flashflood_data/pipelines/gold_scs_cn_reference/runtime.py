"""Plan, fit, and publish immutable Gold SCS-CN references."""

import json
from datetime import datetime, timezone
from math import isfinite

import pyarrow as pa
from pyiceberg.exceptions import CommitFailedException, NoSuchTableError
from pyiceberg.expressions import EqualTo

from flashflood_data.pipelines.gold_basin_flood_assessment.models import (
    BASIN,
    CURVE_NUMBER,
    WEATHER,
    AssessmentRequest,
    canonical,
    digest,
)
from flashflood_data.pipelines.gold_basin_flood_assessment.runtime import (
    build_runtime as build_assessment_runtime,
)
from flashflood_data.pipelines.gold_scs_cn_reference.live_pdir import load_live_pdir_study
from flashflood_data.pipelines.gold_scs_cn_reference.models import (
    ALGORITHM_VERSION,
    HOUR,
    JOB,
    LIVE_PDIR_ALGORITHM_VERSION,
    LIVE_PDIR_MODE,
    POLICY_PATH,
    RAIN_KIND,
    RAIN_WINDOWS,
    SEASONAL_ALGORITHM_VERSION,
    SEASONAL_MODE,
    LivePdirPublishRequest,
    ReferenceRequest,
    SeasonalPublishRequest,
    expected_samples,
)
from flashflood_data.pipelines.gold_scs_cn_reference.seasonal import load_study, study_path
from flashflood_data.shared.gold_scs_cn_reference_tables import REFERENCE, REFERENCE_TABLE
from flashflood_data.shared.metadata.registry import load_dataset_registry
from flashflood_data.shared.metadata.service import MetaRecorder
from flashflood_data.shared.quality.policy import load_quality_policy
from flashflood_data.shared.spark.audit import SparkAudit, SparkAuditRequest
from flashflood_data.shared.spark.manifest import manifest_key
from flashflood_data.shared.spark.models import (
    BuildSignature,
    PinnedSnapshot,
    PublishedSnapshot,
    SparkApplicationRequest,
)
from flashflood_data.storage.iceberg_schemas import table_schema
from flashflood_data.storage.iceberg_tables import IcebergTableStore

_UTC = timezone.utc  # noqa: UP017 - shared project compatibility.


class ReferenceRuntime:
    def __init__(self, assessment):
        self.assessment = assessment
        self.store = assessment.store
        self.tables = IcebergTableStore(assessment.catalog)
        self.meta = MetaRecorder(self.tables)
        self.audit = SparkAudit(self.meta)
        self.policy = load_quality_policy(assessment.root / POLICY_PATH)

    def plan(self, request: ReferenceRequest | SeasonalPublishRequest | LivePdirPublishRequest) -> dict:
        if isinstance(request, SeasonalPublishRequest):
            return self._plan_seasonal(request)
        if isinstance(request, LivePdirPublishRequest):
            return self._plan_live_pdir(request)
        # Assessment and reference jobs select basin versions and audited input revisions alike.
        cutoff = request.as_of_time if request.run_mode == "operational" else None
        scope = AssessmentRequest(
            start=request.reference_end - HOUR, end=request.reference_end,
            as_of_time=request.as_of_time, basin_version=request.basin_version,
            run_mode=request.run_mode,
        )
        basin_snapshot, basin_version, basin_ids, _ = self.assessment._basins(scope, cutoff)
        weather_snapshot = next((pin for pin, _ in self.assessment._audited_snapshots(
            WEATHER, as_of_time=cutoff,
        ) if request.weather_snapshot_id in {None, pin}), None)
        if weather_snapshot is None:
            raise ValueError("no retained audited weather snapshot matches the reference request")
        policy = {
            "rain_source_policy_id": f"gold-rain-{request.run_mode}-v1",
            "minimum_weather_coverage": self.assessment.config.minimum_weather_coverage,
            "allow_pdir_now_fallback": self.assessment.config.allow_pdir_now_fallback,
            "allow_era5_precipitation_fallback": self.assessment.config.allow_era5_precipitation_fallback,
        }
        plan = {
            "request": request.model_dump(mode="json"), "policy": policy,
            "basin_version": basin_version, "basin_ids": basin_ids,
            "pins": {BASIN: basin_snapshot, WEATHER: weather_snapshot},
        }
        return {**plan, "reference_set_id": "ref-set-" + self._signature(plan).value}

    def _load_seasonal(self, request):
        return load_study(study_path(self.assessment.root, request.artifact_dir), request.artifact_sha256)

    def _plan_seasonal(self, request, study=None):
        study = study or self._load_seasonal(request)
        context = study.context
        scope = AssessmentRequest(
            start=study.periods[-1][1] - HOUR, end=study.periods[-1][1], as_of_time=context.as_of_time,
            basin_version=context.basin_version, cn_build_version=context.cn_build_version,
        )
        basin, _, basin_ids, _ = self.assessment._basins(scope, None, pinned_snapshot=context.basin_snapshot)
        cn, _ = self.assessment._curve_number(scope, context.basin_version, None,
                                              pinned_snapshot=context.cn_snapshot)
        if basin != context.basin_snapshot or cn != context.cn_snapshot or not any(
            snapshot == context.weather_snapshot for snapshot, _ in self.assessment._audited_snapshots(WEATHER)
        ):
            raise ValueError("seasonal reference requires the retained audited Silver snapshots from its study")
        if not {item.basin_id for item in study.statistics} <= set(basin_ids):
            raise ValueError("seasonal study contains a basin outside its audited basin snapshot")
        plan = {
            "request": request.model_dump(mode="json"), "pins": context.pins,
            "study": study.metadata, "basin_ids": basin_ids,
        }
        return {**plan, "reference_set_id": "ref-set-" + self._signature(plan).value}

    def _load_live_pdir(self, request):
        return load_live_pdir_study(self.assessment.root, study_path(self.assessment.root, request.artifact_dir))

    def _plan_live_pdir(self, request, study=None):
        study = study or self._load_live_pdir(request)
        published = [
            datetime.fromisoformat(metadata["published_at"]) for pin, metadata in self.assessment._audited_snapshots(WEATHER)
            if pin == study.pins[WEATHER]
        ]
        if not published:
            raise ValueError("PDIR trial requires its retained audited Silver weather snapshot")
        as_of = min(published)
        scope = AssessmentRequest(
            start=study.periods[-1][1] - HOUR, end=study.periods[-1][1], as_of_time=as_of,
            basin_version=study.reference["basin_version"], cn_build_version=study.reference["cn_build_version"],
        )
        basin, _, basin_ids, _ = self.assessment._basins(scope, None, pinned_snapshot=study.pins[BASIN])
        cn, version = self.assessment._curve_number(scope, scope.basin_version, None,
                                                   pinned_snapshot=study.pins[CURVE_NUMBER])
        if (basin != study.pins[BASIN] or cn != study.pins[CURVE_NUMBER] or version != scope.cn_build_version
                or set(basin_ids) != study.reference["thresholds"].keys()):
            raise ValueError("PDIR trial scope or Curve Number differs from its audited Silver inputs")
        plan = {
            "request": request.model_dump(mode="json"), "pins": study.pins,
            "study": study.metadata(as_of), "basin_ids": basin_ids,
        }
        return {**plan, "reference_set_id": "ref-set-" + self._signature(plan).value}

    @staticmethod
    def _algorithm(plan):
        return {
            SEASONAL_MODE: SEASONAL_ALGORITHM_VERSION,
            LIVE_PDIR_MODE: LIVE_PDIR_ALGORITHM_VERSION,
        }.get(plan["request"].get("mode"), ALGORITHM_VERSION)

    def _signature(self, plan) -> BuildSignature:
        identity = {key: value for key, value in plan.items() if key != "reference_set_id"}
        if "study" in plan:
            identity["request"] = {key: value for key, value in plan["request"].items() if key != "artifact_dir"}
        return BuildSignature.create(
            snapshots=tuple(PinnedSnapshot(table, snapshot) for table, snapshot in plan["pins"].items()),
            config_hash=digest(identity), policy_id=self.policy.policy_id,
            algorithm_version=self._algorithm(plan), contract_version="v1",
        )

    def _application(self, plan) -> SparkApplicationRequest:
        signature = self._signature(plan).value
        if plan["reference_set_id"] != "ref-set-" + signature:
            raise ValueError("reference plan identity differs from its pinned inputs")
        return SparkApplicationRequest(
            application_id="gold-reference-" + signature[:24],
            pipeline_run_id=plan["reference_set_id"], pipeline=JOB,
            entrypoint="flashflood_data.pipelines.gold_scs_cn_reference.spark_job",
            snapshots=tuple(PinnedSnapshot(table, pin) for table, pin in sorted(plan["pins"].items())),
            build_signature=signature,
            output_manifest_uri=f"s3://staging/gold/{JOB}/{signature}/rows.json",
            arguments=(canonical(plan),),
        )

    def _published_snapshot(self, set_id):
        try:
            snapshots = self.assessment._audited_snapshots(REFERENCE, job=JOB)
        except NoSuchTableError:
            return None
        return next((sid for sid, metadata in snapshots
                     if metadata.get("reference_set_id") == set_id), None)

    def fit(self, plan) -> dict:
        if self._algorithm(plan) != ALGORITHM_VERSION:
            return plan
        app = self._application(plan)
        if self._published_snapshot(plan["reference_set_id"]) is not None:
            return plan
        if not self.store.exists(manifest_key(app.output_manifest_uri)):
            result = self.assessment.submitter.submit(app)
            if result.status != "succeeded" or result.output_manifest_uri != app.output_manifest_uri:
                raise RuntimeError(result.error_code or "Gold SCS-CN reference fit failed")
        return plan

    def publish(self, plan, orchestrator_run_id) -> dict:
        set_id = plan["reference_set_id"]
        signature = self._signature(plan).value
        if set_id != "ref-set-" + signature:
            raise ValueError("reference plan identity differs from its pinned inputs")
        existing = self._published_snapshot(set_id)
        if existing is not None:
            return {"reference_set_id": set_id, "snapshot_id": existing, "status": "skipped"}
        missing = 0
        algorithm = self._algorithm(plan)
        if algorithm == LIVE_PDIR_ALGORITHM_VERSION:
            request = LivePdirPublishRequest.model_validate(plan["request"])
            study = self._load_live_pdir(request)
            if self._plan_live_pdir(request, study) != plan:
                raise ValueError("PDIR reference plan differs from the approved artifact or its retained snapshots")
            metadata = plan["study"]
            rows = list(study.rows(set_id, datetime.fromisoformat(metadata["as_of_time"])))
            config_hash = metadata["artifact_sha256"]
        elif algorithm == SEASONAL_ALGORITHM_VERSION:
            request = SeasonalPublishRequest.model_validate(plan["request"])
            study = self._load_seasonal(request)
            if self._plan_seasonal(request, study) != plan:
                raise ValueError("seasonal reference plan differs from the approved artifact or its retained snapshots")
            rows = list(study.rows(set_id))
            covered = {(row["basin_id"], row["reference_kind"], row["window_hours"]) for row in rows}
            missing = len(plan["basin_ids"]) * (len(RAIN_WINDOWS) + 2) - len(covered)
            metadata = study.metadata
            config_hash = request.artifact_sha256
        else:
            app = self._application(plan)
            document = json.loads(self.store.read(manifest_key(app.output_manifest_uri)))
            if document.get("build_signature") != app.build_signature:
                raise ValueError("reference fit manifest identity does not match the plan")
            request = ReferenceRequest.model_validate(plan["request"])
            rows = _validate_rows(document["rows"], plan, request)
            metadata = {**plan["request"], **plan["policy"], "basin_version": plan["basin_version"]}
            config_hash = digest([plan["request"], plan["policy"]])
        if missing < 0:
            raise ValueError("seasonal reference contains unexpected basin and signal combinations")
        now = datetime.now(_UTC)
        audit_request = SparkAuditRequest(
            pipeline_run_id=set_id, orchestrator_run_id=orchestrator_run_id, job_name=JOB,
            build_signature=signature, config_hash=config_hash,
            policy_id=self.policy.policy_id, algorithm_version=self._algorithm(plan),
            input_snapshots=tuple(PinnedSnapshot(name, pin) for name, pin in sorted(plan["pins"].items())),
            required_outputs=(REFERENCE,), started_at=now,
            build_metadata={**metadata, "reference_set_id": set_id},
        )
        self.audit.start(audit_request)
        try:
            self._register()
            output = self._commit(rows, set_id)
            warnings = sum(row["quality_status"] == "warning" for row in rows)
            insufficient = warnings + missing
            quality = [
                {
                    "pipeline_run_id": set_id, "dataset_id": REFERENCE,
                    "check_phase": "pre_publish", "rule_id": rule.rule_id,
                    "rule_version": rule.rule_version, "scope_key": set_id,
                    "severity": rule.severity,
                    "status": "failed" if rule.rule_id == "scs_cn_reference_sample" and insufficient else "passed",
                    "observed_value_json": canonical({"references": len(rows), "insufficient": warnings,
                                                       **({"missing": missing} if "study" in plan else {})}),
                    "expected_value_json": None, "failed_row_count": (
                        insufficient if rule.rule_id == "scs_cn_reference_sample" else 0
                    ), "sample_uri": None, "snapshot_table": REFERENCE,
                    "snapshot_id": output.snapshot_id, "checked_at": now,
                }
                for rule in self.policy.rules if rule.enabled
            ]
            self.audit.finalize_success(audit_request, (output,), quality_rows=quality)
        except Exception as error:
            try:
                self.audit.finalize_failure(audit_request, "scs_cn_reference_failed")
            except Exception as audit_error:  # noqa: BLE001 - preserve the original failure.
                error.add_note(f"reference failure audit also failed: {audit_error}")
            raise
        return {"reference_set_id": set_id, "snapshot_id": output.snapshot_id,
                "status": "succeeded", "usable_rows": len(rows) - warnings, "warning_rows": warnings,
                **({"missing_metrics": missing, "artifact_sha256": metadata["artifact_sha256"]} if "study" in plan else {})}

    def _register(self):
        catalog = self.assessment.catalog
        rows = load_dataset_registry(catalog_name=catalog.name,
                                     path=self.assessment.root / "config/shared/metadata.yaml")
        registry = next(row for row in rows if row["dataset_id"] == f"{catalog.name}.{REFERENCE}")
        self.meta.register_dataset(registry)

    def _commit(self, rows, set_id):
        schema = table_schema(REFERENCE_TABLE)
        payload = pa.Table.from_pylist(rows, schema=schema).sort_by("reference_id")
        table = self.tables.ensure_table(REFERENCE_TABLE)
        for _ in range(3):
            table.refresh()
            previous = table.scan(row_filter=EqualTo("reference_set_id", set_id)).to_arrow()
            if previous.num_rows:
                if previous.sort_by("reference_id").to_pylist() != payload.to_pylist():
                    raise ValueError("conflicting immutable SCS-CN reference set")
            else:
                try:
                    table.append(payload)
                except CommitFailedException:
                    continue
                table.refresh()
            snapshot = table.current_snapshot()
            return PublishedSnapshot(REFERENCE, snapshot.snapshot_id, payload.num_rows,
                                     len(snapshot.manifests(table.io)))
        raise CommitFailedException("Gold SCS-CN reference append conflicted three times")


def _validate_rows(rows, plan, request):
    counts = expected_samples(request.reference_start, request.reference_end)
    expected = {(basin, *key) for basin in plan["basin_ids"] for key in counts}
    observed = set()
    times = ("reference_start", "reference_end", "as_of_time")
    for row in rows:
        key = (row["basin_id"], row["reference_kind"], row["window_hours"], row["season"])
        if key not in expected or key in observed:
            raise ValueError("reference fit produced an unknown or duplicate basin/metric key")
        observed.add(key)
        minimum = request.minimum_rain_samples if key[1] == RAIN_KIND else request.minimum_moisture_samples
        required = {
            "reference_set_id": plan["reference_set_id"],
            "reference_id": "ref-" + digest([plan["reference_set_id"], *key]),
            "basin_version": plan["basin_version"], "run_mode": request.run_mode,
            "rain_source_policy_id": plan["policy"]["rain_source_policy_id"],
            "weather_snapshot_id": plan["pins"][WEATHER], "minimum_samples": minimum,
            "minimum_reference_coverage": request.minimum_reference_coverage,
            "minimum_weather_coverage": plan["policy"]["minimum_weather_coverage"],
            "expected_count": counts[key[1:]], "pipeline_run_id": plan["reference_set_id"],
            **{time: plan["request"][time] for time in times},
        }
        if any(row.get(field) != value for field, value in required.items()):
            raise ValueError("reference rows are inconsistent with their pinned plan")
        count, total = row["sample_count"], row["expected_count"]
        coverage = count / total if total else 0.0
        if not 0 <= count <= total or row["coverage_fraction"] != coverage:
            raise ValueError("reference sample coverage is inconsistent")
        p99, q33, q67 = (row[name] for name in ("p99_mm", "q33_m3m3", "q67_m3m3"))
        if row["quality_status"] == "passed":
            values_valid = (
                p99 is not None and isfinite(p99) and p99 > 0 and q33 is None and q67 is None
                if key[1] == RAIN_KIND else
                p99 is None and q33 is not None and q67 is not None and 0 <= q33 <= q67 <= 1
            )
            if count < minimum or coverage < request.minimum_reference_coverage or not values_valid:
                raise ValueError("published reference percentile is outside its qualified domain")
        elif row["quality_status"] != "warning" or any(v is not None for v in (p99, q33, q67)):
            raise ValueError("unqualified reference percentiles must be null with a warning")
        for field in times:
            row[field] = datetime.fromisoformat(row[field])
    if observed != expected:
        raise ValueError("reference fit omitted basin/metric keys")
    return rows


def build_runtime() -> ReferenceRuntime:
    return ReferenceRuntime(build_assessment_runtime())
