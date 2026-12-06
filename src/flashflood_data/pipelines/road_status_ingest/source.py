"""Identity and immutable object publication for operator-provided file batches."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory

from flashflood_data.storage.object_store import ObjectPublisher

MEDIA_TYPES = {"csv": "text/csv", "geojson": "application/geo+json"}


def utc_time(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("timestamp requires a timezone")
    return value.astimezone(UTC)


@dataclass(frozen=True)
class FileBatch:
    source_id: str
    file_format: str
    payload: bytes
    available_at: datetime
    checksum: str
    object_id: str

    @classmethod
    def from_bytes(
        cls, source_id: str, file_format: str, payload: bytes, available_at: datetime,
    ) -> FileBatch:
        if not source_id.strip() or file_format not in MEDIA_TYPES or not payload:
            raise ValueError("road-status batch requires source, CSV/GeoJSON format and payload")
        checksum = sha256(payload).hexdigest()
        object_id = sha256(f"{source_id}\0{file_format}\0{checksum}".encode()).hexdigest()
        return cls(source_id, file_format, payload, utc_time(available_at), checksum, object_id)

    @property
    def object_key(self) -> str:
        return f"road_status/{self.object_id}/source.{self.file_format}"

    def publish(self, publisher: ObjectPublisher, *, run_id: str) -> str:
        with TemporaryDirectory(prefix="road-status-") as directory:
            file_path = Path(directory) / f"source.{self.file_format}"
            file_path.write_bytes(self.payload)
            obj = publisher.publish_file(
                file_path,
                final_key=self.object_key,
                run_id=run_id,
                media_type=MEDIA_TYPES[self.file_format],
            )
        return obj.object_uri
