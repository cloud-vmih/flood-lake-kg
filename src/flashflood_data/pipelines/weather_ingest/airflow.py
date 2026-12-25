"""Airflow TaskFlow factory shared by the dynamic weather DAGs."""

import logging
import os
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
from airflow.exceptions import AirflowFailException, AirflowSkipException
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import Asset, PokeReturnValue, dag, get_current_context, task, task_group

from flashflood_data.core.paths import ProjectPaths
from flashflood_data.pipelines.weather_ingest.changes import BRONZE_ASSET_URI
from flashflood_data.pipelines.weather_ingest.config import load_weather_config
from flashflood_data.pipelines.weather_ingest.fetch_audit import finalize_fetch_attempt_batch
from flashflood_data.pipelines.weather_ingest.live import half_hour_floor, log_archive_deferred
from flashflood_data.pipelines.weather_ingest.models import (
    FetchAttemptRecord,
    FetchedWeatherObject,
    PlannedWeatherObject,
    ScopedWeatherObject,
)
from flashflood_data.pipelines.weather_ingest.planner import (
    batch_documents,
    verify_weather_outcomes,
)
from flashflood_data.shared.batching import batch_object_refs

WEATHER_BRONZE_ASSET = Asset(name="weather_bronze_updated", uri=BRONZE_ASSET_URI)
_LOG = logging.getLogger(__name__)


def build_weather_runtime(config_path: Path, *, read_only: bool = False):
    """Keep geospatial, provider and Iceberg imports out of DAG discovery."""
    from flashflood_data.pipelines.weather_ingest import runtime

    return runtime.build_weather_runtime(config_path, read_only=read_only)


class RepairCampaignTriggerOperator(TriggerDagRunOperator):
    """Trigger only an explicit durable successor, skipping completed campaigns."""

    template_fields = (*TriggerDagRunOperator.template_fields, "continuation_spec")

    def __init__(self, *, continuation_spec, **kwargs):
        super().__init__(
            reset_dag_run=False,
            skip_when_already_exists=True,
            wait_for_completion=False,
            **kwargs,
        )
        self.continuation_spec = continuation_spec

    def execute(self, context):
        spec = self.continuation_spec
        if not spec["trigger"]:
            raise AirflowSkipException("Weather repair has no successor batch")
        if not spec.get("trigger_run_id") or not isinstance(spec.get("conf"), dict):
            raise ValueError("Weather repair successor requires durable run ID and conf")
        self.trigger_run_id = spec["trigger_run_id"]
        self.conf = spec["conf"]
        return super().execute(context)


def build_project_weather_dag(dag_id: str, config_filename: str):
    """Build a weather DAG from one config in the project pipeline directory."""
    config_path = (
        ProjectPaths.discover().root / "config" / "pipelines" / "weather" / config_filename
    )
    return build_weather_dag(dag_id, config_path)


def _boolean(value: object) -> bool:
    return value is True or str(value).strip().lower() in {"1", "true", "yes", "on"}


def build_weather_dag(dag_id: str, config_path: Path):
    """Build one source DAG while keeping all provider logic outside the DAG file."""
    config_path = Path(config_path)
    config = load_weather_config(config_path)
    products = tuple(dict.fromkeys(stream.product for stream in config.streams))
    live_scheduled = bool(
        config.live_enabled_env and _boolean(os.getenv(config.live_enabled_env))
    )
    collector_owned = config_path.stem in os.getenv("WEATHER_GRID_STREAM_SOURCES", "").split(",")
    live_priority = 100 if config.live_schedule or config.provider in {"pdir_now", "gfs_surface"} else 10

    @task(retries=2)
    def register_dynamic_registry() -> dict[str, int]:
        return build_weather_runtime(config_path).register_meta()

    @task(retries=2)
    def check_source_grid() -> dict[str, object] | None:
        runtime = build_weather_runtime(config_path, read_only=True)
        grid = runtime.find_registered_source_grid()
        return grid.to_document() if grid is not None else None

    @task.branch
    def choose_source_grid(existing_grid: dict[str, object] | None) -> str:
        if existing_grid is None:
            return "landing_raw.register_source_grid"
        return "landing_raw.ensure_source_grid"

    @task(retries=2, pool="source_grid_writer", priority_weight=live_priority)
    def register_source_grid() -> dict[str, object]:
        # Recheck after taking the writer slot in case another DAG registered this grid.
        return build_weather_runtime(config_path).ensure_source_grid().to_document()

    @task(trigger_rule="none_failed_min_one_success")
    def ensure_source_grid(
        existing_grid: dict[str, object] | None, registered_grid: dict[str, object] | None
    ) -> dict[str, object]:
        grid = existing_grid if existing_grid is not None else registered_grid
        if grid is None:
            raise AirflowFailException("Source grid registration is missing")
        return grid

    @task(retries=2)
    def load_cursor(grid_document: dict[str, object]) -> dict[str, object]:
        from flashflood_data.pipelines.weather_ingest.grids import GridRegistration

        grid = GridRegistration.from_document(grid_document)
        return build_weather_runtime(config_path).cursor_document(grid.scope_id)

    @task(retries=2)
    def determine_available_end() -> dict[str, str]:
        return build_weather_runtime(config_path).safe_end_document(datetime.now(UTC))

    @task.sensor(mode="reschedule", poke_interval=180, timeout=1200)
    def wait_for_now_slot(mode: str) -> PokeReturnValue:
        if mode != "live":
            return PokeReturnValue(is_done=True, xcom_value={})
        now = datetime.now(UTC)
        end = half_hour_floor(now)
        listing = build_weather_runtime(config_path).list_live_now()
        observed_at = datetime.now(UTC)
        ready = any(item.window.end == end for item in listing)
        if not ready and observed_at < end + timedelta(minutes=15):
            return PokeReturnValue(is_done=False)
        return PokeReturnValue(is_done=True, xcom_value={
            "observed_at": observed_at.isoformat(),
            "assets": [
                {
                    "window": item.window.model_dump(mode="json"), "filename": item.filename,
                    "url": item.url, "revision": item.revision,
                }
                for item in listing
            ],
        })

    @task(retries=2, retry_exponential_backoff=True)
    def plan_expected_windows(
        cursors: dict[str, object],
        safe_ends: dict[str, str],
        mode: str,
        requested_start: str,
        requested_end: str,
        requested_limit: str,
        grid_document: dict[str, object],
        repair_plan_uri: str,
        auto_continue: object,
        campaign_id: str,
        batch_sequence: str,
        weather_run_id: str,
        now_observation: dict[str, object] | None = None,
        recheck_revisions: object = False,
        grid_receipt_uri: str = "",
    ) -> dict[str, object]:
        from flashflood_data.pipelines.weather_ingest.grids import GridRegistration
        from flashflood_data.pipelines.weather_ingest.repair_campaign import RepairCampaignActive

        grid = GridRegistration.from_document(grid_document)
        runtime = build_weather_runtime(config_path)
        if mode == "ingest_manifest":
            from flashflood_data.live.grid_receipts import load_receipt

            receipt = load_receipt(runtime, grid_receipt_uri)
            planned = PlannedWeatherObject.model_validate(receipt.scoped["planned"])
            if (planned.spatial_scope_id, planned.source_grid_version, planned.cell_selection_digest) != (
                grid.scope_id, grid.source_grid_version, grid.cell_selection_digest,
            ):
                raise AirflowFailException("Live grid receipt uses a different registered AOI or grid")
            return {
                "mode": "ingest_manifest", "spatial_scope_id": grid.scope_id,
                "missing": [{"asset_id": planned.asset_id, "grid_receipt_uri": receipt.uri}],
                "existing_object_ids": [],
            }
        if _boolean(auto_continue):
            if mode != "coverage_repair" or not campaign_id:
                raise ValueError("Auto continuation requires a coverage repair campaign")
            return runtime.repair_campaign_plan(
                campaign_id=campaign_id,
                batch_sequence=int(batch_sequence),
                run_id=weather_run_id,
                grid=grid,
            )
        try:
            runtime.assert_no_active_repair_campaign()
        except RepairCampaignActive as error:
            raise AirflowSkipException(str(error)) from error
        if mode == "live":
            if not config.live_schedule:
                raise AirflowFailException("Live mode is available for GSMaP NOW and IFS")
            return runtime.plan_live_document(
                grid, now=datetime.now(UTC),
                limit=int(requested_limit) if requested_limit else None,
                now_observation=now_observation,
            )
        return runtime.plan_document(
            cursors,
            safe_ends,
            mode=mode,
            requested_start=requested_start,
            requested_end=requested_end,
            requested_limit=requested_limit,
            spatial_scope_id=grid.scope_id,
            grid_registration=grid,
            repair_plan_uri=repair_plan_uri,
            **({"recheck_revisions": _boolean(recheck_revisions)}
               if config.provider == "pdir_now" else {}),
        )

    @task(retries=0)
    def extract_missing_batches(plan: dict[str, object]) -> list[list[dict[str, object]]]:
        """Bound mapped task count while retaining every planned provider object."""
        if plan["mode"] == "live":
            latest, other = [], []
            for item in plan["missing"]:
                (latest if item["options"].get("provider_asset_url") else other).append(item)
            return [
                *batch_documents(latest, config.task_batch_size),
                *batch_documents(other, config.task_batch_size),
            ]
        return batch_documents(plan["missing"], config.fetch_batch_size(str(plan["mode"])))

    @task(
        retries=3,
        retry_exponential_backoff=True,
        max_retry_delay=timedelta(minutes=30),
        pool="weather_fetch",
        priority_weight=live_priority,
        max_active_tis_per_dag=1 if (
            config.provider in {"ifs_openmeteo", "gfs_surface"} or any(
                stream.https_fallback_base for stream in config.streams
            )
        ) else None,
    )
    def fetch_missing_or_revised(
        planned_documents: list[dict[str, object]],
        weather_run_id: str,
        grid_document: dict[str, object],
    ) -> list[dict[str, object]]:
        from flashflood_data.pipelines.weather_ingest.grids import GridRegistration
        from flashflood_data.pipelines.weather_ingest.providers.gsmap import (
            ARCHIVE_TRANSPORT_ERRORS,
        )
        from flashflood_data.pipelines.weather_ingest.providers.pdir_now import PdirNowNotPublished

        context = get_current_context()
        task_instance = context["ti"]
        attempt_no = int(task_instance.try_number)
        batch_index = int(task_instance.map_index)
        runtime = build_weather_runtime(config_path)
        grid = GridRegistration.from_document(grid_document)
        if len(planned_documents) == 1 and planned_documents[0].get("grid_receipt_uri"):
            return [{"status": "grid_receipt", "receipt_uri": planned_documents[0]["grid_receipt_uri"]}]
        plans = [PlannedWeatherObject.model_validate(item) for item in planned_documents]
        fetched_documents: list[dict[str, object]] = []
        attempts: list[FetchAttemptRecord] = []
        failure: Exception | None = None
        fetched_batch = runtime.fetch_many(tuple(plans), weather_run_id, grid=grid)
        for planned in plans:
            started_at = datetime.now(UTC)
            try:
                fetched = next(fetched_batch)
                fetched_documents.append(
                    {
                        "status": "available",
                        "attempt_no": attempt_no,
                        "fetched": fetched.model_dump(mode="json"),
                    }
                )
                attempts.append(
                    FetchAttemptRecord(
                        ingest_run_id=weather_run_id,
                        source_id=planned.source_id,
                        asset_id=planned.asset_id,
                        attempt_no=attempt_no,
                        request_fingerprint=planned.request_fingerprint,
                        status="running",
                        started_at=started_at,
                    )
                )
            except Exception as error:  # noqa: BLE001 - Airflow owns batch retries
                response = getattr(error, "response", None)
                pdir_pending = isinstance(error, PdirNowNotPublished)
                pdir_exhausted = (
                    config.provider == "pdir_now" and isinstance(error, httpx.HTTPError)
                    and not pdir_pending and attempt_no > int(task_instance.max_tries)
                )
                attempts.append(
                    FetchAttemptRecord(
                        ingest_run_id=weather_run_id,
                        source_id=planned.source_id,
                        asset_id=planned.asset_id,
                        attempt_no=attempt_no,
                        request_fingerprint=planned.request_fingerprint,
                        status="skipped" if pdir_pending else "failed",
                        started_at=started_at,
                        ended_at=datetime.now(UTC),
                        http_status=getattr(response, "status_code", None),
                        error_code=type(error).__name__,
                    )
                )
                archive_pending = planned.options.get("historical_gap_recovery") and isinstance(
                    error, ARCHIVE_TRANSPORT_ERRORS
                )
                if pdir_pending or pdir_exhausted or archive_pending:
                    if archive_pending:
                        log_archive_deferred(error)
                    if pdir_exhausted:
                        _LOG.warning(
                            "PDIR-Now hour deferred after retries asset_id=%s end=%s error=%s",
                            planned.asset_id, planned.window.end.isoformat(), type(error).__name__,
                        )
                    fetched_documents.append({
                        "status": "no_data", "asset_id": planned.asset_id,
                        "attempt_no": attempt_no,
                    })
                    continue
                failure = error
                break
        ended_at = datetime.now(UTC)
        attempts = finalize_fetch_attempt_batch(
            attempts, failed=failure is not None, ended_at=ended_at
        )
        if failure is not None:
            attempted_ids = {row.asset_id for row in attempts}
            attempts.extend(
                FetchAttemptRecord(
                    ingest_run_id=weather_run_id,
                    source_id=planned.source_id,
                    asset_id=planned.asset_id,
                    attempt_no=attempt_no,
                    request_fingerprint=planned.request_fingerprint,
                    status="skipped",
                    started_at=ended_at,
                    ended_at=ended_at,
                    error_code="BatchNotAttempted",
                )
                for planned in plans
                if planned.asset_id not in attempted_ids
            )
        runtime.stage_fetch_attempts(
            weather_run_id,
            batch_index=batch_index,
            attempt_no=attempt_no,
            rows=attempts,
        )
        if failure is not None:
            raise failure
        return fetched_documents

    @task(retries=2, trigger_rule="all_done", pool="weather_raw_writer")
    def commit_fetch_attempts(weather_run_id: str) -> dict[str, int]:
        return build_weather_runtime(config_path).commit_fetch_attempts(weather_run_id)

    @task(retries=2)
    def scope_fetched_payload(
        fetched_documents: list[dict[str, object]],
        grid_document: dict[str, object],
        weather_run_id: str,
    ) -> list[dict[str, object]]:
        from flashflood_data.pipelines.weather_ingest.grids import GridRegistration
        from flashflood_data.shared.quality import DataQualityBlock

        runtime = build_weather_runtime(config_path)
        grid = GridRegistration.from_document(grid_document)
        results = []
        for fetched_document in fetched_documents:
            if fetched_document.get("status") == "grid_receipt":
                from flashflood_data.live.grid_receipts import load_receipt, restore_scoped

                receipt = load_receipt(runtime, str(fetched_document["receipt_uri"]))
                scoped = restore_scoped(runtime, receipt, runtime.run_staging_dir(weather_run_id) / "collector")
                results.append({"status": "available", "scoped": scoped.model_dump(mode="json")})
                continue
            if fetched_document.get("status") == "no_data":
                results.append(fetched_document)
                continue
            fetched = FetchedWeatherObject.model_validate(fetched_document["fetched"])
            try:
                scoped = runtime.scope_fetched(fetched, grid, run_id=weather_run_id)
            except DataQualityBlock as error:
                if config.provider == "pdir_now":
                    _LOG.warning(
                        "PDIR-Now hour quarantined asset_id=%s end=%s",
                        fetched.planned.asset_id, fetched.planned.window.end.isoformat(),
                    )
                    results.append({"status": "no_data", "asset_id": fetched.planned.asset_id})
                    continue
                raise AirflowFailException(str(error)) from error
            results.append(
                {
                    "status": "available",
                    "attempt_no": fetched_document.get("attempt_no", 1),
                    "scoped": scoped.model_dump(mode="json"),
                }
            )
        return results

    @task(retries=3, pool="weather_raw_writer", priority_weight=live_priority)
    def register_raw_and_meta(
        scoped_documents: list[dict[str, object]], weather_run_id: str
    ) -> list[dict[str, object]]:
        runtime = build_weather_runtime(config_path)
        service = runtime.landing_service()
        results: list[dict[str, object]] = []
        scoped_objects: list[ScopedWeatherObject] = []
        attempt_numbers: set[int] = set()
        for scoped_document in scoped_documents:
            if scoped_document.get("status") == "no_data":
                results.append(scoped_document)
                continue
            scoped_objects.append(ScopedWeatherObject.model_validate(scoped_document["scoped"]))
            attempt_numbers.add(int(scoped_document.get("attempt_no", 1)))
        if len(attempt_numbers) > 1:
            raise ValueError("one weather batch cannot mix Airflow attempt numbers")
        published_batch = service.publish_many(
            scoped_objects,
            run_id=weather_run_id,
            attempt_no=next(iter(attempt_numbers), 1),
        )
        for published in published_batch:
            results.append(
                {
                    "status": published.status,
                    "asset_id": published.asset_id,
                    "object_id": published.object_id,
                    "stream_id": published.stream_id,
                    "product": published.product,
                    "reused": published.reused,
                }
            )
        return results

    @task(retries=0, trigger_rule="none_failed_min_one_success")
    def verify_contiguous_coverage(
        plan: dict[str, object], outcomes: list[list[dict[str, object]]]
    ) -> list[dict[str, object]]:
        return verify_weather_outcomes(plan, outcomes)

    @task(retries=2, pool="weather_raw_writer")
    def advance_cursor(
        plan: dict[str, object], outcomes: list[dict[str, object]], weather_run_id: str
    ) -> dict[str, object]:
        return build_weather_runtime(config_path).advance(plan, outcomes, run_id=weather_run_id)

    @task(retries=2)
    def discover_unparsed_batches(
        _landing_result: dict[str, object], force_reprocess: object
    ) -> list[dict[str, object]]:
        runtime = build_weather_runtime(config_path)
        if _landing_result.get("mode") == "coverage_repair":
            object_ids = tuple(map(str, _landing_result.get("repair_object_ids", ())))
        elif _landing_result.get("mode") == "ingest_manifest":
            # A recovered bridge run must also be able to re-emit a Bronze change.
            object_ids = tuple(map(str, _landing_result["live_object_ids"]))
        elif _landing_result.get("mode") == "live" or config.provider == "pdir_now":
            candidate_key = "pdir_object_ids" if config.provider == "pdir_now" else "live_object_ids"
            candidates = tuple(map(str, _landing_result.get(candidate_key, ())))
            object_ids = runtime.bronze_service().unparsed_objects(
                candidates, config.parser_version, force_reprocess=_boolean(force_reprocess),
                products=products,
            )
        else:
            object_ids = runtime.bronze_service().discover(
                config.source_id,
                parser_version=config.parser_version,
                force_reprocess=_boolean(force_reprocess),
                products=products,
            )
        return batch_object_refs(
            config.source_id,
            object_ids,
            batch_size=config.bronze_task_batch_size,
        )

    @task(retries=2, pool="weather_bronze_writer", priority_weight=live_priority)
    def parse_bronze(batch_ref: dict[str, object], weather_run_id: str) -> dict[str, object]:
        from flashflood_data.shared.quality import DataQualityBlock

        try:
            return (
                build_weather_runtime(config_path)
                .bronze_service()
                .process_batch(
                    str(batch_ref["source_id"]),
                    tuple(map(str, batch_ref["object_ids"])),
                    run_id=weather_run_id,
                    parser_version=config.parser_version,
                )
            )
        except DataQualityBlock as error:
            raise AirflowFailException(str(error)) from error

    @task(retries=2, outlets=[WEATHER_BRONZE_ASSET], priority_weight=live_priority)
    def emit_bronze_change(result: dict[str, object], landing_result: dict[str, object]):
        if (
            config.provider != "pdir_now"
            and landing_result.get("mode") not in {"live", "ingest_manifest"}
            and not _boolean(os.getenv("WEATHER_INCREMENTAL_ENABLED"))
        ):
            raise AirflowSkipException("Incremental weather publication is disabled")
        change_ids = build_weather_runtime(config_path).publish_bronze_change(result)
        if not change_ids:
            raise AirflowSkipException("No new weather slices were published")
        get_current_context()["outlet_events"][WEATHER_BRONZE_ASSET].extra = {
            "change_ids": change_ids,
            "source_id": config.source_id,
            "bronze_snapshot_id": result["snapshot_id"],
        }

    @task(retries=2, trigger_rule="none_failed_min_one_success", pool="weather_raw_writer",
          priority_weight=live_priority)
    def publish_bronze_update(
        results: list[dict[str, object]], landing_result: dict[str, object],
    ) -> dict[str, object]:
        progress = landing_result.get("now_progress")
        watermark = (
            build_weather_runtime(config_path).confirm_live_now(
                progress, run_id=str(progress["weather_run_id"]),
            )
            if progress is not None else None
        )
        return {
            "source_id": config.source_id,
            "published_objects": sum(len(result.get("object_ids", ())) for result in results),
            "asset": "weather_bronze_updated",
            "live_watermark": watermark,
        }

    @task(
        retries=0,
        trigger_rule="all_done",
        pool="default_pool" if config.retention_class == "durable" else "weather_raw_writer",
    )
    def expire_transient_raw() -> dict[str, object]:
        if config.retention_class == "durable":
            return {"eligible": 0, "expired": [], "failed": {}}
        return build_weather_runtime(config_path).expire_transient_raw(datetime.now(UTC))

    @task(retries=0, trigger_rule="all_done")
    def cleanup_weather_staging(weather_run_id: str) -> dict[str, object]:
        return build_weather_runtime(config_path).cleanup_run_staging(weather_run_id)

    @task(retries=0)
    def finalize_weather_run(
        bronze_result: dict[str, object],
        raw_cleanup: dict[str, object],
        staging_cleanup: dict[str, object],
    ) -> dict[str, object]:
        """Keep a failed upstream stage visible in the final DAG-run state."""
        return {
            "bronze": bronze_result,
            "raw_cleanup": raw_cleanup,
            "staging_cleanup": staging_cleanup,
        }

    @task(retries=2)
    def continue_weather_repair(
        plan: dict[str, object],
        finalized: dict[str, object],
        weather_run_id: str,
    ) -> dict[str, object]:
        """Compute a successor only after every finalization dependency succeeds."""
        if not plan.get("campaign_id"):
            return {"trigger": False, "status": "standalone", "trigger_run_id": None, "conf": None}
        return build_weather_runtime(config_path).continue_repair_campaign(
            plan, run_id=weather_run_id
        )

    @task_group(group_id="landing_raw")
    def landing_raw_group(
        weather_run_id: str,
        mode: str,
        requested_start: str,
        requested_end: str,
        requested_limit: str,
        repair_plan_uri: str,
        auto_continue: object,
        campaign_id: str,
        batch_sequence: str,
        recheck_revisions: object,
        grid_receipt_uri: str,
    ):
        registry = register_dynamic_registry()
        existing_grid = check_source_grid()
        grid_branch = choose_source_grid(existing_grid)
        registered_grid = register_source_grid()
        grid = ensure_source_grid(existing_grid, registered_grid)
        registry >> existing_grid
        grid_branch >> [registered_grid, grid]
        cursors = load_cursor(grid)
        safe_ends = determine_available_end()
        now_observation = (
            wait_for_now_slot(mode) if config.live_enabled_env == "GSMAP_NOW_LIVE_ENABLED" else None
        )
        plan = plan_expected_windows(
            cursors,
            safe_ends,
            mode,
            requested_start,
            requested_end,
            requested_limit,
            grid,
            repair_plan_uri,
            auto_continue,
            campaign_id,
            batch_sequence,
            weather_run_id,
            now_observation,
            recheck_revisions,
            grid_receipt_uri,
        )
        missing = extract_missing_batches(plan)
        fetched = fetch_missing_or_revised.partial(
            weather_run_id=weather_run_id, grid_document=grid
        ).expand(planned_documents=missing)
        attempts_committed = commit_fetch_attempts(weather_run_id)
        fetched >> attempts_committed
        scoped = scope_fetched_payload.partial(
            grid_document=grid, weather_run_id=weather_run_id
        ).expand(fetched_documents=fetched)
        attempts_committed >> scoped
        registered = register_raw_and_meta.partial(weather_run_id=weather_run_id).expand(
            scoped_documents=scoped
        )
        verified = verify_contiguous_coverage(plan, registered)
        return advance_cursor(plan, verified, weather_run_id), registered, plan

    @task_group(group_id="bronze")
    def bronze_group(
        landing_result: dict[str, object], weather_run_id: str, force_reprocess: object
    ):
        batches = discover_unparsed_batches(landing_result, force_reprocess)
        parsed = parse_bronze.partial(weather_run_id=weather_run_id).expand(batch_ref=batches)
        emitted = emit_bronze_change.partial(landing_result=landing_result).expand(result=parsed)
        summary = publish_bronze_update(parsed, landing_result)
        emitted >> summary
        return summary

    @dag(
        dag_id=dag_id,
        description=f"Catch up {config.source_id} Raw objects and parse them into Bronze Iceberg",
        schedule=None if collector_owned else (config.live_schedule if live_scheduled else config.schedule),
        start_date=datetime(2026, 1, 1, tzinfo=UTC),
        catchup=False,
        max_active_runs=1,
        is_paused_upon_creation=True,
        default_args={"retries": 2},
        tags=["source", "dynamic", config.source_id, "minio", "iceberg"],
    )
    def weather_dag():
        weather_run_id = "{{ run_id }}"
        default_mode = "live" if live_scheduled else "catchup"
        mode = "{{ dag_run.conf.get('mode', '" + default_mode + "') }}"
        requested_start = "{{ dag_run.conf.get('start', '') if dag_run else '' }}"
        requested_end = "{{ dag_run.conf.get('end', '') if dag_run else '' }}"
        requested_limit = "{{ dag_run.conf.get('object_limit', dag_run.conf.get('max_objects', '')) if dag_run else '' }}"
        repair_plan_uri = "{{ dag_run.conf.get('repair_plan_uri', '') if dag_run else '' }}"
        force_reprocess = "{{ dag_run.conf.get('force_reprocess', false) if dag_run else false }}"
        auto_continue = "{{ dag_run.conf.get('auto_continue', false) if dag_run else false }}"
        campaign_id = "{{ dag_run.conf.get('campaign_id', '') if dag_run else '' }}"
        batch_sequence = "{{ dag_run.conf.get('batch_sequence', '') if dag_run else '' }}"
        recheck_revisions = "{{ dag_run.conf.get('recheck_revisions', false) if dag_run else false }}"
        grid_receipt_uri = "{{ dag_run.conf.get('grid_receipt_uri', '') if dag_run else '' }}"
        landed, registered, plan = landing_raw_group(
            weather_run_id,
            mode,
            requested_start,
            requested_end,
            requested_limit,
            repair_plan_uri,
            auto_continue,
            campaign_id,
            batch_sequence,
            recheck_revisions,
            grid_receipt_uri,
        )
        bronze_result = bronze_group(landed, weather_run_id, force_reprocess)
        raw_cleanup = expire_transient_raw()
        staging_cleanup = cleanup_weather_staging(weather_run_id)
        bronze_result >> [raw_cleanup, staging_cleanup]
        registered >> [raw_cleanup, staging_cleanup]
        finalized = finalize_weather_run(bronze_result, raw_cleanup, staging_cleanup)
        continuation = continue_weather_repair(plan, finalized, weather_run_id)
        RepairCampaignTriggerOperator(
            task_id="trigger_next_repair_batch",
            trigger_dag_id=dag_id,
            continuation_spec=continuation,
        )

    return weather_dag()
