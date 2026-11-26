"""Checksummed, immutable repair worklists and receipts on shared staging."""

import json
import os
import tempfile
from hashlib import sha256
from pathlib import Path

from flashflood_data.pipelines.weather_ingest.coverage_repair import _canonical


def checksum(payload: dict) -> str:
    """Digest canonical JSON, independently of insertion order."""
    return sha256(_canonical(payload)).hexdigest()


class RepairWorklistStore:
    """Publish immutable artifacts before atomically advancing their checkpoint."""

    def __init__(self, root: Path):
        self.root = Path(root).resolve()

    def _path(self, uri):
        path = Path(uri)
        if ".." in path.parts:
            raise ValueError("unsafe worklist artifact path")
        path = (self.root / path).resolve()
        if not path.is_relative_to(self.root) or path == self.root:
            raise ValueError("unsafe worklist artifact path")
        return path

    @staticmethod
    def _number(value):
        if type(value) is not int or value < 0:
            raise ValueError("invalid worklist sequence or generation")
        return value

    def _generation(self, generation):
        return f"generation-{self._number(generation):06d}"

    def _write(self, uri, payload, *, immutable=True):
        path = self._path(uri)
        content = _canonical({"payload": payload, "checksum": checksum(payload)})
        path.parent.mkdir(parents=True, exist_ok=True)
        fd, name = tempfile.mkstemp(prefix=".worklist-", dir=path.parent)
        try:
            with os.fdopen(fd, "wb") as stream:
                stream.write(content)
                stream.flush()
                os.fsync(stream.fileno())
            if immutable:
                try:
                    os.link(name, path)
                except FileExistsError:
                    if path.read_bytes() != content:
                        raise ValueError("immutable worklist artifact already exists") from None
            else:
                os.replace(name, path)
            directory = os.open(path.parent, os.O_DIRECTORY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
        finally:
            if os.path.exists(name):
                os.unlink(name)
        return str(path)

    def read_artifact(self, uri):
        document = json.loads(self._path(uri).read_bytes())
        if document.get("checksum") != checksum(document.get("payload", {})):
            raise ValueError("worklist artifact checksum mismatch")
        return document

    def write_segment(self, generation: int, index: int, payload: dict) -> str:
        uri = f"{self._generation(generation)}/segments/{self._number(index):06d}.json"
        return self._write(uri, payload)

    def write_build_state(self, generation: int, payload: dict) -> str:
        return self._write(
            f"{self._generation(generation)}/build-state.json", payload, immutable=False
        )

    def read_build_state(self, generation: int) -> dict | None:
        uri = f"{self._generation(generation)}/build-state.json"
        return self.read_artifact(uri)["payload"] if self._path(uri).exists() else None

    def manifest_uri(self, generation: int) -> str:
        return str(self._path(f"{self._generation(generation)}/manifest.json"))

    def finalize(self, generation: int, payload: dict) -> str:
        """Validate every segment and its counters before publishing readiness."""
        totals = {"total_windows": 0, "complete_windows": 0, "pending_items": 0}
        work_ids = set()
        seen_segments = set()
        expected_directory = self._path(f"{self._generation(generation)}/segments")
        for ref in payload["segments"]:
            path = self._path(ref["uri"])
            if path.parent != expected_directory or path in seen_segments:
                raise ValueError("invalid or duplicate worklist segment path")
            seen_segments.add(path)
            document = self.read_artifact(ref["uri"])
            if document["checksum"] != ref["checksum"]:
                raise ValueError("worklist segment reference checksum mismatch")
            segment = document["payload"]
            actual = {
                "total_windows": segment["total_windows"],
                "complete_windows": segment["complete_windows"],
                "pending_items": len(segment["items"]),
            }
            if not 0 <= actual["complete_windows"] <= actual["total_windows"]:
                raise ValueError("worklist coverage counter mismatch")
            if actual["total_windows"] - actual["complete_windows"] > actual["pending_items"]:
                raise ValueError("worklist coverage counter mismatch")
            if actual["pending_items"] and actual["complete_windows"] == actual["total_windows"]:
                raise ValueError("worklist coverage counter mismatch")
            for key, count in actual.items():
                if type(count) is not int or ref.get(key) != count:
                    raise ValueError("worklist segment counter mismatch")
                totals[key] += count
            for item in segment["items"]:
                if item["work_id"] in work_ids:
                    raise ValueError("duplicate worklist work identity")
                work_ids.add(item["work_id"])
        if any(payload.get(key) != value for key, value in totals.items()):
            raise ValueError("worklist manifest counter mismatch")
        return self._write(self.manifest_uri(generation), payload)

    def read_batch(self, manifest_uri: str, offset: int, limit: int) -> list[dict]:
        self._number(offset)
        if type(limit) is not int or limit < 1:
            raise ValueError("worklist batch limit must be positive")
        manifest = self.read_artifact(manifest_uri)["payload"]
        if offset > manifest["pending_items"]:
            raise ValueError("worklist batch offset exceeds pending items")
        result, position = [], 0
        for ref in manifest["segments"]:
            stop = position + ref["pending_items"]
            if stop > offset and position < offset + limit:
                document = self.read_artifact(ref["uri"])
                if document["checksum"] != ref["checksum"]:
                    raise ValueError("worklist segment reference checksum mismatch")
                items = document["payload"]["items"]
                if len(items) != ref["pending_items"]:
                    raise ValueError("worklist segment counter mismatch")
                result.extend(items[max(0, offset - position) : offset + limit - position])
            position = stop
            if len(result) == limit:
                break
        return result

    def write_receipt(self, sequence: int, payload: dict) -> str:
        return self._write(f"receipts/{self._number(sequence):06d}.json", payload)

    def read_receipt(self, sequence: int) -> dict | None:
        uri = f"receipts/{self._number(sequence):06d}.json"
        return self.read_artifact(uri) if self._path(uri).exists() else None

    def write_migration(self, payload: dict) -> str:
        return self._write("migration.json", payload)
