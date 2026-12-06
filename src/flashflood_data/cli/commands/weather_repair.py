"""Prepare durable Weather repair before activating a source DAG."""

import json
import subprocess
from datetime import UTC, datetime
from pathlib import Path
from typing import Annotated

import typer

from flashflood_data.core.paths import ProjectPaths
from flashflood_data.pipelines.weather_ingest.repair_campaign import RepairCampaignActive

WEATHER_CONFIGS = {
    "gsmap_standard": "gsmap_standard.yaml",
    "gsmap_now": "gsmap_now.yaml",
    "era5_land": "era5_land.yaml",
    "ifs": "ifs.yaml",
}


def utc_bound(value: str, option: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        raise typer.BadParameter("expected an ISO timestamp in UTC", param_hint=option) from exc
    if parsed.tzinfo is None or parsed.utcoffset() != UTC.utcoffset(parsed):
        raise typer.BadParameter("timestamp must use explicit UTC (+00:00 or Z)", param_hint=option)
    return parsed.astimezone(UTC)


def _run_airflow(args):
    return subprocess.run(["airflow", *args], capture_output=True, text=True, check=False)


class SourceRunConflict(RuntimeError):
    """An unfinished ordinary run would resume when the DAG is unpaused."""

    def __init__(self, run_ids):
        self.run_ids = run_ids
        super().__init__("source has unfinished non-campaign runs")


def _run_rows(dag_id):
    result = _run_airflow(["dags", "list-runs", dag_id, "--output", "json"])
    if result.returncode:
        raise RuntimeError("Airflow run lookup failed")
    output = result.stdout.strip()
    rows = [] if output == "No dag runs found." else json.loads(output)
    if not isinstance(rows, list):
        raise TypeError("Airflow run lookup returned invalid JSON")
    return rows


def _assert_no_other_source_run(rows, campaign_id=None):
    allowed_prefix = (
        "coverage_repair__" if campaign_id is None else f"coverage_repair__{campaign_id}__"
    )
    blocking = [
        row["run_id"]
        for row in rows
        if row.get("state") in {"running", "queued"}
        and not str(row.get("run_id", "")).startswith(allowed_prefix)
    ]
    if blocking:
        raise SourceRunConflict(blocking)


def _existing_run(dag_id, run_id, campaign_id):
    rows = _run_rows(dag_id)
    _assert_no_other_source_run(rows, campaign_id)
    return next((row for row in rows if row.get("run_id") == run_id), None)


def _ensure_run(dag_id, run_id, conf):
    existing = _existing_run(dag_id, run_id, conf["campaign_id"])
    if existing is not None:
        if existing.get("state") == "failed":
            raise RuntimeError("Existing campaign run failed; retry its failed tasks")
        return True
    result = _run_airflow(
        ["dags", "trigger", dag_id, "--run-id", run_id, "--conf", json.dumps(conf, sort_keys=True)]
    )
    if result.returncode:
        # Two CLI clients may prepare the same active campaign concurrently.
        existing = _existing_run(dag_id, run_id, conf["campaign_id"])
        if existing is None or existing.get("state") == "failed":
            raise RuntimeError("Airflow run trigger failed")
        return True
    return False


def start_weather_coverage_repair(
    source: Annotated[str, typer.Option("--source")],
    start: Annotated[str, typer.Option("--start")],
    end: Annotated[str, typer.Option("--end")],
    limit: Annotated[int | None, typer.Option("--limit", min=1)] = None,
    next_batch_limit: Annotated[int | None, typer.Option("--next-batch-limit", min=1)] = None,
    repair_strategy: Annotated[str | None, typer.Option("--repair-strategy")] = None,
    migrate_to_worklist: Annotated[bool, typer.Option("--migrate-to-worklist")] = False,
    root: Annotated[Path | None, typer.Option("--root")] = None,
    prepare_only: Annotated[bool, typer.Option("--prepare-only")] = False,
    unpause: Annotated[bool, typer.Option("--unpause")] = False,
) -> None:
    """Start/resume automatic bounded repair of already-ingested Weather windows."""
    if source not in WEATHER_CONFIGS:
        raise typer.BadParameter(
            "choose one of: " + ", ".join(WEATHER_CONFIGS), param_hint="--source"
        )
    begin, finish = utc_bound(start, "--start"), utc_bound(end, "--end")
    if finish <= begin:
        raise typer.BadParameter("--end must follow --start", param_hint="--end")
    if prepare_only and unpause:
        raise typer.BadParameter("--prepare-only cannot be combined with --unpause")
    if repair_strategy not in (None, "cursor", "worklist-v1"):
        raise typer.BadParameter("choose cursor or worklist-v1", param_hint="--repair-strategy")
    if migrate_to_worklist and repair_strategy is not None:
        raise typer.BadParameter("migration cannot be combined with --repair-strategy")
    if (repair_strategy == "worklist-v1" or migrate_to_worklist) and not source.startswith(
        "gsmap_"
    ):
        raise typer.BadParameter("worklist-v1 is currently supported only for GSMaP")
    maximum = 1 if source == "era5_land" else 168 if source.startswith("gsmap_") else 24
    # Keep the original default so existing campaigns can resume unchanged.
    limit = min(maximum, 24) if limit is None else limit
    if limit > maximum:
        raise typer.BadParameter(f"limit must be within 1..{maximum}", param_hint="--limit")
    if next_batch_limit is not None and next_batch_limit > maximum:
        raise typer.BadParameter(
            f"limit must be within 1..{maximum}", param_hint="--next-batch-limit"
        )
    from flashflood_data.pipelines.weather_ingest.runtime import build_weather_runtime

    paths = ProjectPaths.discover(root)
    prepared = None
    try:
        if not prepare_only:
            # A paused DAG can still have a RUNNING DagRun with only SCHEDULED
            # tasks. Checking live tasks alone misses this and unpause resumes it.
            _assert_no_other_source_run(_run_rows(f"{source}_ingest"))
        runtime = build_weather_runtime(
            paths.root / "config/pipelines/weather" / WEATHER_CONFIGS[source],
            root=paths.root,
            read_only=True,
        )
        options = {} if repair_strategy is None else {"strategy": repair_strategy}
        prepared = runtime.start_repair_campaign(start=begin, end=finish, limit=limit, **options)
        output = dict(prepared)
        if migrate_to_worklist and prepared.get("status") != "completed":
            from flashflood_data.pipelines.weather_ingest.repair_campaign import RepairCampaign

            output.update(
                RepairCampaign(runtime).request_worklist_migration(
                    campaign_id=prepared["campaign_id"]
                )
            )
        if next_batch_limit is not None and prepared.get("status") != "completed":
            from flashflood_data.pipelines.weather_ingest.repair_campaign import RepairCampaign

            tuned = RepairCampaign(runtime).configure_next_batch(
                limit=next_batch_limit, campaign_id=prepared["campaign_id"]
            )
            output["next_batch_limit"] = tuned["next_object_limit"]
        if not prepare_only and prepared.get("conf") is not None:
            output["run_reused"] = _ensure_run(
                prepared["dag_id"], prepared["trigger_run_id"], prepared["conf"]
            )
            if unpause:
                _assert_no_other_source_run(_run_rows(prepared["dag_id"]), prepared["campaign_id"])
                result = _run_airflow(["dags", "unpause", prepared["dag_id"]])
                if result.returncode:
                    raise RuntimeError("Airflow DAG activation failed")
        typer.echo(json.dumps(output, sort_keys=True, allow_nan=False))
    except (OSError, ValueError, TypeError, RuntimeError) as exc:
        # Preserve the durable control on CLI failure. Raw command output may
        # contain configuration details; only emit a safe recovery envelope.
        error = {
            "status": "failed",
            "error_code": "weather_campaign_start_failed",
            "error_type": type(exc).__name__,
        }
        if isinstance(exc, RepairCampaignActive):
            error.update(
                error_code="weather_campaign_active",
                active_campaign=exc.campaign,
                hint="Resume/finish the active campaign using its original bounds and limit. Do not delete control.json to change scope.",
            )
        if isinstance(exc, SourceRunConflict):
            error.update(
                error_code="weather_campaign_other_run_active",
                blocking_run_ids=exc.run_ids,
                hint="Finish or explicitly stop the old run first; this command did not unpause the DAG.",
            )
        if prepared is not None:
            error.update(
                campaign_id=prepared["campaign_id"],
                trigger_run_id=prepared.get("trigger_run_id"),
            )
            error.setdefault(
                "hint",
                "Campaign saved; inspect the DagRun and retry failed tasks or rerun this command.",
            )
        typer.echo(json.dumps(error, sort_keys=True), err=True)
        raise typer.Exit(code=1) from exc
