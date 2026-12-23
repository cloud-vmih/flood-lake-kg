"""Durable references shared by the grid collector, worker and Airflow."""

import json
import re
from hashlib import sha256
from pathlib import Path, PurePosixPath
from tempfile import TemporaryDirectory
from urllib.parse import urlsplit

from pydantic import BaseModel, ConfigDict, ValidationError, model_validator

from flashflood_data.pipelines.static_landing.models import LandingManifest
from flashflood_data.pipelines.weather_ingest.live import TRANSPORT_OPTIONS
from flashflood_data.pipelines.weather_ingest.models import ScopedWeatherObject
from flashflood_data.shared.contracts.source_objects import SourceObjectRow
from flashflood_data.storage.object_store import ObjectPublisher

TOPIC = "weather.payload.ready.v1"
_PREFIX = "weather/grid-live/v1"
SOURCES = {
    "pdir_now": ("pdir_now", "pdir_now_hourly"),
    "gsmap_now": ("gsmap", "gauge_now_v8"),
    "gfs_surface": ("gfs_surface", "noaa_gfs_surface_flux"),
}


class InvalidGridReceipt(ValueError):
    """Immutable receipt evidence is invalid, independently of runtime availability."""


def receipt_key(uri):
    match = re.fullmatch(rf"s3://staging/{_PREFIX}/([0-9a-f]{{64}})\.json", uri)
    if not match:
        raise ValueError("invalid Live grid receipt URI")
    return f"staging/{_PREFIX}/{match[1]}.json"


def _raw_key(uri, bucket):
    ref = urlsplit(uri)
    parts = PurePosixPath(ref.path.lstrip("/")).parts
    if (ref.scheme, ref.netloc) != ("s3", bucket) or ref.query or ref.fragment:
        raise ValueError("invalid grid payload or manifest storage URI")
    if len(parts) < 8 or parts[0] != "weather" or ".." in parts:
        raise ValueError("grid payload or manifest is outside weather Raw")
    return f"{bucket}/{ref.path.lstrip('/')}"


class GridReceipt(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    source_key: str
    row: SourceObjectRow
    scoped: dict

    @model_validator(mode="after")
    def compatible(self):
        source = SOURCES.get(self.source_key)
        scoped = self.scoped_object(Path(self.scoped["filename"]))
        planned = scoped.planned
        if not source == (self.row.source_id, self.row.product) == (planned.source_id, planned.product):
            raise ValueError("grid receipt source mismatch")
        if Path(scoped.filename).name != scoped.filename or scoped.filename in {".", ".."}:
            raise ValueError("invalid grid receipt filename")
        if (self.row.asset_id, self.row.checksum, self.row.size_bytes) != (
            planned.asset_id, scoped.scoped_payload_checksum, scoped.scoped_payload_size_bytes,
        ):
            raise ValueError("grid receipt differs from Raw object")
        selection = json.loads(self.row.selection_json)
        if (planned.source_version, scoped.spatial_scope_id, scoped.source_grid_version) != (
            self.row.source_version, selection["spatial_scope_id"], selection["source_grid_version"],
        ):
            raise ValueError("grid receipt scope differs from Raw object")
        return self

    def scoped_object(self, local: Path):
        return ScopedWeatherObject.model_validate({**self.scoped, "path": local})

    def require_grid(self, grid):
        selection = json.loads(self.row.selection_json)
        receipt_grid = (
            selection["spatial_scope_id"], selection["source_grid_version"],
            selection.get("cell_selection_digest"),
        )
        if receipt_grid != (grid.scope_id, grid.source_grid_version, grid.cell_selection_digest):
            raise InvalidGridReceipt("grid receipt does not match the current grid or AOI")

    @property
    def event_id(self):
        return sha256(f"{TOPIC}:grid:{self.row.object_id}".encode()).hexdigest()

    @property
    def uri(self):
        return f"s3://staging/{_PREFIX}/{self.event_id}.json"

    def event(self):
        planned = self.scoped["planned"]
        return {
            "event_type": TOPIC, "schema_version": 1, "event_id": self.event_id,
            "kind": "grid", "source_key": self.source_key,
            "source_id": self.row.source_id, "product": self.row.product,
            "scope_id": planned["spatial_scope_id"], "window_start": planned["window"]["start"],
            "window_end": planned["window"]["end"], "model_run_time": self.row.model_run_time,
            "provider_revision": self.row.checksum, "available_at": self.row.available_at,
            "detected_at": json.loads(self.row.provider_metadata_json).get("live_detected_at"),
            "asset_id": self.row.asset_id, "object_id": self.row.object_id,
            "payload_format": self.row.media_type, "payload_uri": self.row.object_uri,
            "sha256": self.row.checksum, "manifest_uri": self.row.manifest_uri,
            "receipt_uri": self.uri,
        }


def stage_receipt(runtime, key, scoped, run_id):
    # Transport options (including signed URLs) are never stored in the receipt.
    row = runtime.landing_service().stage_live_object(scoped, run_id=run_id)
    document = scoped.model_dump(mode="json", exclude={"path"})
    document["planned"]["options"] = {
        name: value for name, value in document["planned"]["options"].items()
        if name not in TRANSPORT_OPTIONS
    }
    receipt = GridReceipt(source_key=key, row=row, scoped=document)
    bucket, path = receipt_key(receipt.uri).split("/", 1)
    publisher = ObjectPublisher(runtime.object_store, bucket)
    if publisher.find_existing(path, "application/json"):
        return load_receipt(runtime, receipt.uri)
    with TemporaryDirectory(prefix="grid-receipt-") as folder:
        local = Path(folder) / "receipt.json"
        local.write_text(receipt.model_dump_json(), encoding="utf-8")
        publisher.publish_file(local, final_key=path, run_id=run_id, media_type="application/json")
    return receipt


def load_receipt(runtime, uri):
    payload = runtime.object_store.read(receipt_key(uri))
    try:
        receipt = GridReceipt.model_validate_json(payload)
    except (ValidationError, KeyError, TypeError) as error:
        raise InvalidGridReceipt("invalid stored grid receipt") from error
    row = receipt.row
    if receipt.uri != uri:
        raise InvalidGridReceipt("grid receipt does not match its storage identity")
    if (
        row.source_id != runtime.config.source_id
        or row.source_version != runtime.config.source_version
        or not any(row.product == stream.product for stream in runtime.config.streams)
    ):
        raise InvalidGridReceipt("grid receipt does not belong to this weather pipeline")
    try:
        manifest_key = _raw_key(row.manifest_uri, runtime.settings.raw_bucket)
        payload_key = _raw_key(row.object_uri, runtime.settings.raw_bucket)
    except ValueError as error:
        raise InvalidGridReceipt("invalid grid Raw references") from error
    if manifest_key != f"{payload_key}.manifest.json":
        raise InvalidGridReceipt("grid receipt manifest and payload have different identities")
    manifest_bytes = runtime.object_store.read(manifest_key)
    try:
        manifest = LandingManifest.model_validate_json(manifest_bytes)
    except ValidationError as error:
        raise InvalidGridReceipt("invalid immutable Raw manifest") from error
    for field in ("object_id", "asset_id", "source_id", "source_version", "product",
                  "object_uri", "checksum", "size_bytes"):
        if getattr(row, field) != getattr(manifest, field):
            raise InvalidGridReceipt("grid receipt differs from immutable Raw manifest")
    if manifest.model_dump(mode="json")["selection"] != json.loads(row.selection_json):
        raise InvalidGridReceipt("grid receipt selection differs from immutable Raw manifest")
    return receipt


def load_event_receipt(runtime, event):
    receipt = load_receipt(runtime, event["receipt_uri"])
    if receipt.event() != event:
        raise InvalidGridReceipt("Kafka grid event differs from its durable receipt")
    return receipt


def restore_scoped(runtime, receipt, directory):
    directory.mkdir(parents=True, exist_ok=True)
    local = directory / receipt.scoped["filename"]
    key = _raw_key(receipt.row.object_uri, runtime.settings.raw_bucket)
    runtime.object_store.download(key, local)
    if local.stat().st_size != receipt.row.size_bytes or sha256(local.read_bytes()).hexdigest() != receipt.row.checksum:
        raise InvalidGridReceipt("grid payload checksum or size mismatch")
    return receipt.scoped_object(local)
