"""Checksum-verified Gold Impact artifacts with bounded transport retries."""

import errno
import gzip
import json
import logging
import re
from datetime import datetime
from io import TextIOWrapper
from pathlib import Path
from tempfile import TemporaryDirectory
from time import sleep

from flashflood_data.pipelines.gold_impact.checkpoints import file_sha256

_LOG = logging.getLogger(__name__)
_RETRY_ERRNOS = {errno.ETIMEDOUT, errno.ECONNRESET, errno.ECONNABORTED, errno.EPIPE}
_RETRY_MESSAGES = ("curlcode: 28", "timeout", "timed out", "network_connection", "slowdown")
_RETRY_DELAYS = (0.5, 1.5)
_GZIP_LEVEL = 3


def _json_value(value):
    if isinstance(value, datetime):
        return value.isoformat()
    raise TypeError(f"Unsupported Gold Impact artifact value: {type(value).__name__}")


def write_gzip_document(path, document):
    with (
        path.open("wb") as file,
        gzip.GzipFile(
            fileobj=file,
            filename="document.json",
            mode="wb",
            mtime=0,
            compresslevel=_GZIP_LEVEL,
        ) as stream,
        TextIOWrapper(stream, encoding="utf-8") as text,
    ):
        json.dump(
            document,
            text,
            default=_json_value,
            separators=(",", ":"),
            sort_keys=True,
            allow_nan=False,
        )


def read_gzip_document(path):
    with gzip.open(path, mode="rt", encoding="utf-8") as text:
        return json.load(text)


def _retry_transport(action, operation):
    for attempt in range(len(_RETRY_DELAYS) + 1):
        try:
            return operation()
        except OSError as error:
            transient = error.errno in _RETRY_ERRNOS or any(
                marker in str(error).lower() for marker in _RETRY_MESSAGES
            )
            if not transient or attempt == len(_RETRY_DELAYS):
                raise
            _LOG.warning(
                "impact_artifact_transport_retry action=%s attempt=%s", action, attempt + 1
            )
            sleep(_RETRY_DELAYS[attempt])


def _artifact_key(release_id, kind, checksum):
    if (
        not re.fullmatch(r"[a-z0-9-]+", release_id)
        or kind not in {"plan", "computed"}
        or not re.fullmatch(r"[0-9a-f]{64}", checksum)
    ):
        raise ValueError("Invalid Gold Impact staging reference")
    return f"staging/gold/impact/{release_id}/{kind}-{checksum}.json.gz"


class ImpactArtifacts:
    """Publish deterministic documents independently of their computation."""

    def __init__(self, store):
        self.store = store

    def publish_file(self, release_id, kind, path, checksum):
        key = _artifact_key(release_id, kind, checksum)

        def upload_and_verify():
            if not self.store.exists(key):
                self.store.upload(path, key, {})
            if self.store.sha256(key) != checksum:
                raise ValueError("Gold Impact staging checksum does not match")

        # Checking after a retry also handles an upload that finished but lost its acknowledgment.
        _retry_transport("publish", upload_and_verify)
        return {"release_id": release_id, "artifact_key": key, "sha256": checksum}

    def write(self, release_id, kind, document):
        with TemporaryDirectory(prefix="impact-") as directory:
            path = Path(directory) / "document.json.gz"
            write_gzip_document(path, document)
            return self.publish_file(release_id, kind, path, file_sha256(path))

    def read(self, reference, kind):
        release_id, checksum = reference["release_id"], reference["sha256"]
        key = _artifact_key(release_id, kind, checksum)
        if reference["artifact_key"] != key:
            raise ValueError("Gold Impact staging reference does not match its stage")
        with TemporaryDirectory(prefix="impact-") as directory:
            path = Path(directory) / "document.json.gz"
            _retry_transport("download", lambda: self.store.download(key, path))
            if file_sha256(path) != checksum:
                raise ValueError("Gold Impact staging checksum does not match")
            return read_gzip_document(path)
