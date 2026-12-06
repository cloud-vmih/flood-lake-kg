"""Parse CSV and GeoJSON reports while retaining every original record."""

from __future__ import annotations

import csv
import io
import json
from dataclasses import dataclass
from datetime import datetime

from flashflood_data.pipelines.road_status_ingest.source import FileBatch


@dataclass(frozen=True)
class SourceReport:
    source_id: str
    object_id: str
    source_row_number: int
    available_at: datetime
    properties: dict
    geometry: dict | None = None
    geojson_feature: dict | None = None

    @property
    def record_id(self) -> str | None:
        feature_id = self.geojson_feature.get("id") if self.geojson_feature else None
        value = self.properties.get("report_id", feature_id)
        return str(value).strip() if value is not None and str(value).strip() else None

    @property
    def payload_json(self) -> str:
        return json.dumps(
            self.geojson_feature or {"properties": self.properties, "geometry": self.geometry},
            ensure_ascii=False, sort_keys=True, allow_nan=False,
        )


def _csv_rows(text: str):
    reader = csv.DictReader(io.StringIO(text, newline=""), strict=True)
    if not reader.fieldnames or len(set(reader.fieldnames)) != len(reader.fieldnames):
        raise ValueError("CSV requires a unique header")
    for row in reader:
        if None in row:
            raise ValueError("CSV row has fields outside its header")
        yield row, None, None


def _geojson_rows(text: str):
    document = json.loads(text)
    if not isinstance(document, dict) or document.get("type") != "FeatureCollection":
        raise ValueError("GeoJSON input must be a FeatureCollection")
    if "crs" in document:
        raise ValueError("GeoJSON uses WGS84 longitude and latitude")
    for feature in document["features"]:
        if feature.get("type") != "Feature" or not isinstance(feature.get("properties"), dict):
            raise ValueError("GeoJSON reports require Feature properties")
        yield feature["properties"], feature.get("geometry"), feature


def parse_batch(batch: FileBatch) -> tuple[SourceReport, ...]:
    text = batch.payload.decode("utf-8-sig")
    rows = _csv_rows(text) if batch.file_format == "csv" else _geojson_rows(text)
    return tuple(
        SourceReport(batch.source_id, batch.object_id, row_number, batch.available_at, props, geom, feature)
        for row_number, (props, geom, feature) in enumerate(rows, start=1)
    )


def restore_report(raw: dict) -> SourceReport:
    payload = json.loads(raw["payload_json"])
    return SourceReport(
        raw["source_id"], raw["object_id"], raw["source_row_number"], raw["available_at"],
        payload["properties"], payload.get("geometry"),
        payload if payload.get("type") == "Feature" else None,
    )
