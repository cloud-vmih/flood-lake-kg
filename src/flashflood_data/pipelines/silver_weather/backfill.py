"""Run each monthly weather backfill application in its own writer slot."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable, Mapping
from dataclasses import asdict
from datetime import UTC, datetime
from typing import Any

from flashflood_data.pipelines.silver_weather.pipeline import (
    ALGORITHM_VERSION,
    WEATHER_OUTPUTS,
    WeatherBuildPlan,
    plan_weather_build,
)
from flashflood_data.pipelines.silver_weather.runtime import (
    WeatherSilverRuntime,
    weather_application_request,
)
from flashflood_data.shared.metadata.service import MetaRecorder
from flashflood_data.shared.spark.audit import SparkAudit, SparkAuditRequest
from flashflood_data.shared.spark.models import PublishedSnapshot

_WEIGHTS, _VALUES = WEATHER_OUTPUTS


class WeatherBackfill:
    """Translate the existing weather build into independent Spark submissions."""

    def __init__(self, runtime: WeatherSilverRuntime, *, audit: SparkAudit | None = None) -> None:
        self.runtime = runtime
        self.audit = audit if audit is not None else SparkAudit(MetaRecorder(runtime.tables))

    def plan(
        self,
        conf: Mapping[str, Any],
        *,
        started_at: datetime,
        max_map_length: int = 1024,
    ) -> dict[str, object]:
        mode = conf.get("mode", "normal")
        if mode == "normal":
            plan = self.runtime.plan()
        elif mode == "coverage_repair":
            requested = conf.get("month_allowlist")
            if not isinstance(requested, list) or not requested:
                raise ValueError("coverage_repair requires a month_allowlist")
            plan = self.runtime.plan(
                month_allowlist=requested,
                repair_plan_checksum=conf.get("repair_plan_checksum"),
                predecessor_dirty_months=conf.get("predecessor_dirty_months", ()),
            )
        else:
            raise ValueError("unknown Silver weather mode")

        months: tuple[str, ...] = ()
        if _VALUES in plan.missing_outputs:
            bronze = next(s for s in plan.snapshots if s.table == "bronze.weather_raster_slice")
            available = self.runtime._weather_months(bronze)
            if not set(plan.month_allowlist) <= set(available):
                raise ValueError("repair month has no pinned Bronze weather")
            months = plan.month_allowlist or available
        if len(months) > max_map_length:
            raise ValueError(f"weather backfill exceeds the Airflow map length of {max_map_length}")
        return {
            "plan": plan.to_document(),
            "started_at": started_at.isoformat(),
            "months": list(months),
        }

    def _load(self, work: Mapping[str, Any]) -> WeatherBuildPlan:
        plan = WeatherBuildPlan.from_document(work["plan"])
        expected = plan_weather_build(
            plan.snapshots,
            config_hash=self.runtime.config_hash,
            history=(),
            month_allowlist=plan.month_allowlist,
            repair_plan_checksum=plan.repair_plan_checksum,
        )
        if (
            plan.build_signature != expected.build_signature
            or plan.config_hash != expected.config_hash
            or plan.job_name != expected.job_name
            or plan.pipeline_run_id != expected.pipeline_run_id
        ):
            raise ValueError("weather backfill plan signature mismatch")
        return plan

    @staticmethod
    def _audit_request(
        plan: WeatherBuildPlan, work: Mapping[str, Any], orchestrator_run_id: str
    ) -> SparkAuditRequest:
        return SparkAuditRequest(
            pipeline_run_id=plan.pipeline_run_id,
            orchestrator_run_id=orchestrator_run_id,
            job_name=plan.job_name,
            build_signature=plan.build_signature,
            config_hash=plan.config_hash,
            policy_id="silver-weather-v1",
            algorithm_version=ALGORITHM_VERSION,
            input_snapshots=plan.snapshots,
            required_outputs=plan.missing_outputs,
            started_at=datetime.fromisoformat(work["started_at"]).astimezone(UTC),
        )

    def _run_batch(
        self, plan: WeatherBuildPlan, month: str | None, orchestrator_run_id: str
    ) -> dict[str, object]:
        outputs = (_WEIGHTS,) if month is None else (_VALUES,)
        request = weather_application_request(
            plan, orchestrator_run_id=orchestrator_run_id, outputs=outputs, batch_month=month
        )
        published, auxiliary, quality = self.runtime._run_application(request, outputs)
        return {
            "month": month,
            "build_signature": request.build_signature,
            "manifest": request.output_manifest_uri,
            "outputs": [asdict(snapshot) for snapshot in (*published, *auxiliary)],
            "quality": [{**row, "checked_at": row["checked_at"].isoformat()} for row in quality],
        }

    def prepare(self, work: Mapping[str, Any], *, orchestrator_run_id: str) -> dict[str, object]:
        plan = self._load(work)
        if plan.action == "skip":
            return {}
        self.runtime._prepare_outputs()
        request = self._audit_request(plan, work, orchestrator_run_id)
        self.audit.start(request)
        if _WEIGHTS in plan.missing_outputs:
            return self._run_batch(plan, None, orchestrator_run_id)
        return {}

    def run_month(
        self, work: Mapping[str, Any], month: str, *, orchestrator_run_id: str
    ) -> dict[str, object]:
        plan = self._load(work)
        if month not in work["months"]:
            raise ValueError("month is outside the pinned weather backfill plan")
        return self._run_batch(plan, month, orchestrator_run_id)

    def _latest(
        self, candidates: Mapping[str, list[PublishedSnapshot]]
    ) -> dict[str, PublishedSnapshot]:
        latest = {}
        for name, outputs in candidates.items():
            table = self.runtime.catalog.load_table(tuple(name.split(".")))
            sequences = {}
            for snapshot_id in {row.snapshot_id for row in outputs}:
                snapshot = table.snapshot_by_id(snapshot_id)
                if snapshot is None or snapshot.sequence_number is None:
                    raise ValueError(f"weather backfill snapshot is missing: {name} {snapshot_id}")
                sequences[snapshot_id] = snapshot.sequence_number
            latest[name] = max(outputs, key=lambda row: sequences[row.snapshot_id])
        return latest

    def finalize(
        self,
        work: Mapping[str, Any],
        weights: Mapping[str, Any] | None,
        month_results: Iterable[Mapping[str, Any] | None],
        *,
        orchestrator_run_id: str,
    ) -> dict[str, object]:
        plan = self._load(work)
        if plan.action == "skip":
            return {"status": "skipped", "build_signature": plan.build_signature}
        request = self._audit_request(plan, work, orchestrator_run_id)
        try:
            months = tuple(work["months"])
            by_month = {}
            for result in month_results:
                if result is None:
                    continue
                month = result["month"]
                if month in by_month:
                    raise ValueError(f"duplicate weather backfill result for month {month}")
                by_month[month] = result
            if set(by_month) != set(months) or bool(weights) != (_WEIGHTS in plan.missing_outputs):
                raise ValueError("weather backfill is missing required batch results")
            batches = [by_month[month] for month in months]
            candidates = defaultdict(list)
            quality_rows = []
            for result in ([weights] if weights else []) + batches:
                if result["build_signature"] != request.build_signature:
                    raise ValueError("weather backfill batch came from a different build")
                for output in result["outputs"]:
                    snapshot_row = PublishedSnapshot(**output)
                    candidates[snapshot_row.table].append(snapshot_row)
                quality_rows.extend(
                    {**row, "checked_at": datetime.fromisoformat(row["checked_at"])}
                    for row in result["quality"]
                )
            latest = self._latest(candidates)
            outputs = tuple(latest[name] for name in plan.missing_outputs)
            auxiliary = latest.get("quarantine.rejected_rows")
            self.audit.finalize_success(
                request,
                outputs,
                auxiliary_outputs=() if auxiliary is None else (auxiliary,),
                quality_rows=tuple(quality_rows),
            )
            return {
                "status": "succeeded",
                "build_signature": request.build_signature,
                "outputs": [row.table for row in outputs],
                "selection_manifests": [batch["manifest"] for batch in batches],
            }
        except Exception as error:
            try:
                self.audit.finalize_failure(request, f"weather_{type(error).__name__.lower()}")
            except Exception as audit_error:  # noqa: BLE001 - retain the primary fault
                error.add_note(f"weather backfill failure audit also failed: {audit_error}")
            raise
