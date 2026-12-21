"""Durable, write-once records for scoped dashboard operations."""

import json
import os
import tempfile
from hashlib import sha256
from pathlib import Path

HASH = r"^[0-9a-f]{64}$"


def directory() -> Path:
    return Path(os.getenv("DASHBOARD_OPERATIONS_DIR", "/opt/airflow/staging/dashboard-operations"))


def canonical(record: dict) -> bytes:
    return json.dumps(record, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode()


def record_id(record: dict) -> str:
    return sha256(canonical(record)).hexdigest()


def put_once(path: Path, payload: bytes, *, shared: bool = False) -> bool:
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as stream:
        temporary = Path(stream.name)
        try:
            stream.write(payload)
            stream.flush()
            if shared:
                os.fchmod(stream.fileno(), 0o644)
            os.fsync(stream.fileno())
            try:
                os.link(temporary, path)
            except FileExistsError:
                return False
            descriptor = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(descriptor)
            finally:
                os.close(descriptor)
            return True
        finally:
            temporary.unlink()


def read(path: Path) -> dict | None:
    try:
        return json.loads(path.read_bytes())
    except FileNotFoundError:
        return None
