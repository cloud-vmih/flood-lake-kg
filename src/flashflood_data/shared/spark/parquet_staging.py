"""Immutable Parquet checkpoints shared by staged Spark applications."""

import hashlib
import json
import re
from pathlib import Path
from uuid import uuid4

CHECKPOINT_ROOT = Path("/opt/flashflood/spark-checkpoints")


def _digest(value):
    data = json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return hashlib.sha256(data.encode()).hexdigest()


def _directory(root, signature, stage, name, relative, *, namespace):
    prefix = re.escape(f"{namespace}/{signature}/{stage}")
    if not re.fullmatch(f"{prefix}/[0-9a-f]{{32}}/{re.escape(name)}", relative):
        raise ValueError("Spark staging receipt has an invalid path")
    result = (root / relative).resolve()
    if not result.is_relative_to(root.resolve()):
        raise ValueError("Spark staging receipt escapes the checkpoint root")
    return result


def _checksum(directory):
    files = sorted(directory.glob("part-*.parquet"))
    if not (directory / "_SUCCESS").is_file() or not files:
        raise FileNotFoundError(f"Spark stage output is incomplete: {directory}")
    checksums = []
    for file in files:
        hasher = hashlib.sha256()
        with file.open("rb") as stream:
            for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                hasher.update(chunk)
        checksums.append((file.name, hasher.hexdigest()))
    return _digest(checksums)


def write_dataset(frame, root, signature, stage, name, *, namespace):
    relative = f"{namespace}/{signature}/{stage}/{uuid4().hex}/{name}"
    directory = _directory(root, signature, stage, name, relative, namespace=namespace)
    frame.write.mode("errorifexists").parquet(directory.as_uri())
    saved = frame.sparkSession.read.parquet(directory.as_uri())
    return {
        "path": relative,
        "checksum": _checksum(directory),
        "schema_hash": _digest(saved.schema.simpleString()),
        "row_count": saved.count(),
    }


def check_dataset(root, signature, stage, name, receipt, *, namespace):
    directory = _directory(root, signature, stage, name, receipt["path"], namespace=namespace)
    if _checksum(directory) != receipt["checksum"]:
        raise ValueError("Spark staging data checksum mismatch")
    return directory


def read_dataset(spark, root, signature, stage, name, receipt, *, namespace):
    directory = check_dataset(root, signature, stage, name, receipt, namespace=namespace)
    frame = spark.read.parquet(directory.as_uri())
    if _digest(frame.schema.simpleString()) != receipt["schema_hash"]:
        raise ValueError("Spark staging schema mismatch")
    return frame
