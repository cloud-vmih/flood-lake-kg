"""Offline entry points for previewing OpenWeather Bronze and Silver rows."""

import csv
import json
import re
from datetime import datetime
from pathlib import Path
from typing import Annotated

import httpx
import typer
from dotenv import dotenv_values
from pydantic import TypeAdapter

from flashflood_data.pipelines.silver_weather.openweather import (
    MonitoringPoint,
    aggregate_minute_forecasts,
)
from flashflood_data.pipelines.weather_ingest.openweather import Capture
from flashflood_data.pipelines.weather_ingest.tomorrow import (
    PRODUCT,
    TomorrowCapture,
    collect_minute_capture,
)


def _read_capture(raw_dir: Path) -> Capture:
    raw = (raw_dir / "response.json").read_bytes()
    metadata = {}
    for line in (raw_dir / "metadata.txt").read_text(encoding="utf-8").splitlines():
        if line.strip():
            key, value = line.split("=", 1)
            if key in metadata:
                raise ValueError(f"duplicate metadata field: {key}")
            metadata[key] = value.strip()
    product = metadata.get("product", "one_call_1min")
    if metadata.get("source_id") == "tomorrow_io":
        if product != PRODUCT or metadata.get("source_version") != "v4":
            raise ValueError("expected Tomorrow.io v4 precipitation_1min capture")
        return TomorrowCapture(
            raw, location_id=metadata["location_id"], request_id=metadata["request_id"],
            retrieved_at=datetime.fromisoformat(metadata["retrieved_at"]),
        )
    return Capture(
        raw,
        location_id=metadata["location_id"],
        request_id=metadata["request_id"],
        retrieved_at=datetime.fromisoformat(metadata["retrieved_at"]),
        interval_minutes={"one_call_1min": 1, "one_call_15min": 15}[product],
    )


def preview_openweather_bronze(
    raw_dir: Annotated[Path, typer.Argument(help="Directory with response.json and metadata.txt")],
) -> None:
    """Emit Bronze rows as JSON lines from a local forecast capture."""
    try:
        rows = _read_capture(raw_dir).parse()
    except (KeyError, OSError, TypeError, ValueError) as exc:
        typer.echo(f"Forecast capture could not be parsed: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    for row in rows:
        typer.echo(json.dumps(row, allow_nan=False))


def evaluate_tomorrow(
    raw_dirs: Annotated[list[Path], typer.Argument(help="Archived Tomorrow.io capture directories")],
    observations: Annotated[Path | None, typer.Option(help="Independent minute rainfall CSV")] = None,
    mapping: Annotated[Path | None, typer.Option(help="Optional versioned basin mapping")] = None,
    min_coverage: Annotated[float, typer.Option(min=0, max=1)] = 1,
) -> None:
    """Measure matched forecast errors and coverage without calling Tomorrow.io."""
    from flashflood_data.pipelines.silver_tomorrow.evaluation import evaluate

    try:
        captures = [_read_capture(path) for path in raw_dirs]
        if any(not isinstance(capture, TomorrowCapture) for capture in captures):
            raise ValueError("expected only Tomorrow.io captures")
        points = TypeAdapter(list[MonitoringPoint]).validate_json(mapping.read_bytes()) if mapping else []
        rows = []
        if observations:
            with observations.open(newline="", encoding="utf-8-sig") as stream:
                reader = csv.DictReader(stream)
                columns = {"entity_type", "entity_id", "basin_version",
                           "valid_start", "valid_end", "rainfall_mm"}
                if not columns <= set(reader.fieldnames or ()):
                    raise ValueError("observations CSV is missing required columns")
                rows = list(reader)
        result = evaluate([capture.parse() for capture in captures], rows,
                          points=points, min_coverage=min_coverage)
    except (OSError, KeyError, TypeError, ValueError, AttributeError) as exc:
        typer.echo(f"Cannot evaluate Tomorrow.io forecasts: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    typer.echo(json.dumps(result, allow_nan=False, indent=2))


def preview_openweather_silver(
    raw_dirs: Annotated[list[Path], typer.Argument(help="Directories with local Raw captures")],
    mapping: Annotated[Path, typer.Option(help="JSON array of versioned basin monitoring points")],
    as_of: Annotated[str, typer.Option(help="Only use captures available by this ISO timestamp")],
    start: Annotated[str, typer.Option(help="Inclusive minute-aligned ISO timestamp")],
    end: Annotated[str, typer.Option(help="Exclusive minute-aligned ISO timestamp")],
    min_coverage: Annotated[float, typer.Option(help="Required fraction of mapped point weight")],
    publish: Annotated[bool, typer.Option(help="Persist Raw, Meta, Bronze and Silver")] = False,
    smoke_namespace: Annotated[str | None, typer.Option(help="Isolate writes in smoke_*")] = None,
) -> None:
    """Preview basin rainfall locally, or publish the batch to the lakehouse."""
    try:
        points = TypeAdapter(list[MonitoringPoint]).validate_json(mapping.read_bytes())
        captures = [_read_capture(path) for path in raw_dirs]
        products = {(capture.source_id, capture.interval_minutes) for capture in captures}
        if len(products) != 1:
            raise ValueError("all captures must use the same provider and forecast interval")
        _, interval_minutes = products.pop()
        options = {
            "as_of": datetime.fromisoformat(as_of),
            "valid_start": datetime.fromisoformat(start),
            "valid_end": datetime.fromisoformat(end),
            "min_coverage": min_coverage,
        }
        if smoke_namespace and (
            not publish or re.fullmatch(r"smoke_[a-z0-9_]+", smoke_namespace) is None
        ):
            raise ValueError("--smoke-namespace requires --publish and a smoke_* identifier")
        if publish:
            from flashflood_data.core.lakehouse import LakehouseSettings
            from flashflood_data.pipelines.weather_ingest.openweather_publish import (
                publish_point_forecasts,
            )
            from flashflood_data.storage.iceberg import load_polaris_catalog
            from flashflood_data.storage.iceberg_tables import IcebergTableStore
            from flashflood_data.storage.object_store import ObjectPublisher, PyArrowS3ObjectStore

            settings = LakehouseSettings()
            result = publish_point_forecasts(
                captures, points, **options, smoke_namespace=smoke_namespace,
                store=IcebergTableStore(load_polaris_catalog(settings)),
                publisher=ObjectPublisher(
                    PyArrowS3ObjectStore.from_settings(settings), settings.raw_bucket,
                ),
            )
            typer.echo(json.dumps(result))
            return
        rows = aggregate_minute_forecasts([capture.parse() for capture in captures], points,
                                          interval_minutes=interval_minutes, **options)
    except (KeyError, OSError, RuntimeError, TypeError, ValueError) as exc:
        typer.echo(f"Point forecast processing failed: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    for row in rows:
        typer.echo(json.dumps(row, allow_nan=False))


def fetch_tomorrow_forecast(
    location_id: Annotated[str, typer.Option()],
    latitude: Annotated[float, typer.Option(min=-90, max=90)],
    longitude: Annotated[float, typer.Option(min=-180, max=180)],
    output_dir: Annotated[Path, typer.Option(file_okay=False, exists=True, writable=True)],
) -> None:
    """Make one Tomorrow.io request and save a local Raw capture."""
    try:
        if not location_id.strip() or any(char.isspace() for char in location_id):
            raise ValueError("location-id must be non-empty and contain no whitespace")
        key = dotenv_values(".env").get("TOMORROW_API_KEY") or ""
        with httpx.Client(timeout=30) as client:
            folder = collect_minute_capture(
                client, api_key=key, location_id=location_id, latitude=latitude,
                longitude=longitude, output_dir=output_dir,
            )
    except (OSError, RuntimeError, ValueError) as exc:
        typer.echo(f"Tomorrow.io acquisition failed: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    typer.echo(str(folder))


def process_tomorrow_silver(
    mapping: Annotated[Path, typer.Option(help="JSON array of versioned pilot monitoring points")],
    smoke_namespace: Annotated[str, typer.Option(help="Existing smoke_* archive namespace")],
    as_of: Annotated[str, typer.Option(help="ISO timestamp for revision selection")],
    start: Annotated[str, typer.Option(help="Inclusive forecast minute in ISO format")],
    end: Annotated[str, typer.Option(help="Exclusive forecast minute in ISO format")],
    min_coverage: Annotated[float, typer.Option(help="Required fraction of mapped point weight")],
) -> None:
    """Publish basin forecast from existing Tomorrow.io Bronze rows in a pilot namespace."""
    from flashflood_data.core.lakehouse import LakehouseSettings
    from flashflood_data.pipelines.silver_tomorrow.runtime import publish_basin_forecast
    from flashflood_data.storage.iceberg import load_polaris_catalog
    from flashflood_data.storage.iceberg_tables import IcebergTableStore

    try:
        points = TypeAdapter(list[MonitoringPoint]).validate_json(mapping.read_bytes())
        result = publish_basin_forecast(
            IcebergTableStore(load_polaris_catalog(LakehouseSettings())),
            points, namespace=smoke_namespace, as_of=datetime.fromisoformat(as_of),
            valid_start=datetime.fromisoformat(start), valid_end=datetime.fromisoformat(end),
            min_coverage=min_coverage,
        )
    except (KeyError, OSError, RuntimeError, TypeError, ValueError) as exc:
        typer.echo(f"Tomorrow.io Silver processing failed: {exc}", err=True)
        raise typer.Exit(code=1) from exc
    typer.echo(json.dumps(result))
