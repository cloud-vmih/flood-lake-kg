"""Command-line entry points for supported local pipeline operations."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Annotated

import typer

from flashflood_data.cli.commands.bronze import bronze_app
from flashflood_data.cli.commands.monitoring import monitor_app
from flashflood_data.cli.commands.openweather import (
    evaluate_tomorrow,
    fetch_tomorrow_forecast,
    preview_openweather_bronze,
    preview_openweather_silver,
    process_tomorrow_silver,
)
from flashflood_data.cli.commands.weather_repair import (
    WEATHER_CONFIGS as _WEATHER_CONFIGS,
)
from flashflood_data.cli.commands.weather_repair import (
    start_weather_coverage_repair,
)
from flashflood_data.cli.commands.weather_repair import (
    utc_bound as _utc_bound,
)
from flashflood_data.core.paths import ProjectPaths
from flashflood_data.pipelines.static_landing.runtime import build_static_landing_service
from flashflood_data.pipelines.study_area.pipeline import build_study_area_pipeline
from flashflood_data.pipelines.study_area.routing import build_routing_aoi

app = typer.Typer(no_args_is_help=True)
app.add_typer(bronze_app, name="bronze")
app.add_typer(monitor_app, name="monitor-tomorrow")
bronze_app.command("preview-openweather")(preview_openweather_bronze)
bronze_app.command("preview-point-forecast")(preview_openweather_bronze)
app.command("preview-openweather-silver")(preview_openweather_silver)
app.command("process-point-forecast")(preview_openweather_silver)
app.command("process-tomorrow-silver")(process_tomorrow_silver)
app.command("fetch-tomorrow-forecast")(fetch_tomorrow_forecast)
app.command("evaluate-tomorrow")(evaluate_tomorrow)
app.command(name="start-weather-coverage-repair")(start_weather_coverage_repair)

RootOption = Annotated[Path | None, typer.Option("--root")]
SourcesOption = Annotated[list[str] | None, typer.Option("--source")]
JsonSummaryOption = Annotated[bool, typer.Option("--json-summary")]
RunIdOption = Annotated[str | None, typer.Option("--run-id")]

STATIC_LANDING_SOURCE_IDS = (
    "sonla_admin_2025",
    "gadm_vnm_4_1",
    "hydrobasins_v1c",
    "basinatlas_v10",
    "hydrorivers_v10",
    "worldpop_vnm_2025",
    "geofabrik_vietnam_snapshot",
    "cop_dem_glo30_2024_1",
    "soilgrids_2_0",
    "esa_worldcover_2021_v200",
    "hysogs250m",
)
MANUAL_STATIC_LANDING_SOURCE_IDS = ("unep_wcmc_mountain_class_2002",)


def _audit_aoi_report(root: Path | None) -> dict[str, object]:
    from flashflood_data.pipelines.study_area.diagnostics import audit_aoi_coverage

    return audit_aoi_coverage(ProjectPaths.discover(root).root)


@app.command(name="audit-aoi-coverage")
def audit_aoi(
    root: RootOption = None,
    output: Annotated[Path | None, typer.Option("--output")] = None,
) -> None:
    """Read AOI coverage without rebuilding AOIs or writing lakehouse tables."""
    try:
        report = _audit_aoi_report(root)
        payload = json.dumps(report, sort_keys=True, allow_nan=False) + "\n"
        if output is not None:
            output.parent.mkdir(parents=True, exist_ok=True)
            with output.open("x", encoding="utf-8") as stream:
                stream.write(payload)
    except (OSError, TypeError, ValueError) as exc:
        typer.echo(
            json.dumps(
                {
                    "status": "failed",
                    "error_code": "aoi_audit_failed",
                    "error_type": type(exc).__name__,
                }
            ),
            err=True,
        )
        raise typer.Exit(code=1) from exc
    typer.echo(payload.rstrip())


@app.command(name="plan-weather-coverage-repair")
def plan_weather_coverage(
    source: Annotated[str, typer.Option("--source")],
    start: Annotated[str, typer.Option("--start")],
    end: Annotated[str, typer.Option("--end")],
    output: Annotated[Path, typer.Option("--output")],
    limit: Annotated[int, typer.Option("--limit", min=1)] = 24,
    root: RootOption = None,
) -> None:
    """Audit a bounded ingested interval and save an immutable Weather repair plan."""
    if source not in _WEATHER_CONFIGS:
        raise typer.BadParameter(
            "choose one of: " + ", ".join(_WEATHER_CONFIGS), param_hint="--source"
        )
    begin, finish = _utc_bound(start, "--start"), _utc_bound(end, "--end")
    if finish <= begin:
        raise typer.BadParameter("--end must follow --start", param_hint="--end")
    from flashflood_data.pipelines.weather_ingest.coverage_repair import write_repair_plan
    from flashflood_data.pipelines.weather_ingest.runtime import build_weather_runtime

    paths = ProjectPaths.discover(root)
    config_path = paths.root / "config" / "pipelines" / "weather" / _WEATHER_CONFIGS[source]
    try:
        runtime = build_weather_runtime(config_path, root=paths.root, read_only=True)
        report = runtime.coverage_repair_report(start=begin, end=finish, limit=limit)
        write_repair_plan(report, output)
    except (OSError, TypeError, ValueError) as exc:
        typer.echo(
            json.dumps(
                {
                    "status": "failed",
                    "error_code": "coverage_plan_failed",
                    "error_type": type(exc).__name__,
                }
            ),
            err=True,
        )
        raise typer.Exit(code=1) from exc
    typer.echo(json.dumps(report, sort_keys=True, allow_nan=False))


@app.command(name="build-aoi")
def build_aoi(
    root: RootOption = None,
    run_id: RunIdOption = None,
    json_summary: JsonSummaryOption = False,
) -> None:
    """Bootstrap administrative inputs and build the five canonical L12 AOIs."""
    del json_summary
    try:
        result = build_study_area_pipeline(root).run(run_id)
    except (OSError, TypeError, ValueError) as exc:
        typer.echo(
            json.dumps({"error_code": "aoi_build_failed", "status": "failed"}),
            err=True,
        )
        raise typer.Exit(code=1) from exc
    typer.echo(json.dumps(result.to_document(), sort_keys=True))


@app.command(name="build-routing-aoi")
def build_road_routing_aoi(root: RootOption = None) -> None:
    """Build the versioned routing AOI from existing administrative boundaries."""
    try:
        version = build_routing_aoi(root)
    except (OSError, ValueError) as exc:
        typer.echo(
            json.dumps(
                {
                    "status": "failed",
                    "error_code": "routing_aoi_build_failed",
                    "message": str(exc),
                }
            ),
            err=True,
        )
        raise typer.Exit(code=1) from exc
    typer.echo(json.dumps({"status": "completed", "routing_aoi_version": version}))


@app.command(name="land-static")
def land_static(
    root: RootOption = None,
    source: SourcesOption = None,
    run_id: RunIdOption = None,
    json_summary: JsonSummaryOption = False,
) -> None:
    """Land validated static source objects in MinIO and register their Iceberg inventory."""
    del json_summary
    requested = source or list(STATIC_LANDING_SOURCE_IDS)
    unknown = sorted(set(requested) - {*STATIC_LANDING_SOURCE_IDS, *MANUAL_STATIC_LANDING_SOURCE_IDS})
    if unknown:
        raise typer.BadParameter(
            f"unknown static landing source: {', '.join(unknown)}", param_hint="--source"
        )
    try:
        service = build_static_landing_service(root)
    except (OSError, TypeError, ValueError) as exc:
        typer.echo(
            json.dumps({"error_code": "configuration_error", "status": "failed"}),
            err=True,
        )
        raise typer.Exit(code=2) from exc
    summary = service.run(requested, run_id)
    typer.echo(json.dumps(summary.model_dump(mode="json"), sort_keys=True))
    if summary.status != "completed":
        raise typer.Exit(code=1)
