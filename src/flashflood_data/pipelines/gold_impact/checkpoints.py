"""Bounded local checkpoints shared by the Gold Impact worker's subprocesses."""

import logging
import re
from hashlib import file_digest, sha256
from pathlib import Path
from shutil import copyfile

from flashflood_data.storage.atomic import atomic_target

_LOG = logging.getLogger(__name__)
_SHA = re.compile(r"[0-9a-f]{64}")
_KEEP = {"computed": 4, "road_context": 2}
_VERSION = "v1"


def file_sha256(path: Path) -> str:
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


class ImpactCheckpoints:
    """Cache immutable, verified gzip files outside the lifetime of one task."""

    def __init__(self, root: Path):
        self.root = root / _VERSION

    def _folder(self, kind: str):
        if kind not in _KEEP:
            raise ValueError(f"unknown Impact checkpoint type {kind}")
        return self.root / kind

    @staticmethod
    def _prefix(key: str):
        return sha256(key.encode()).hexdigest()

    def find(self, kind: str, key: str):
        folder = self._folder(kind)
        try:
            for path in sorted(folder.glob(f"{self._prefix(key)}-*.json.gz")):
                checksum = path.name.removesuffix(".json.gz").rsplit("-", 1)[-1]
                if _SHA.fullmatch(checksum) and file_sha256(path) == checksum:
                    return path, checksum
                _LOG.warning("impact_checkpoint_corrupt kind=%s file=%s", kind, path.name)
        except OSError:
            _LOG.warning("impact_checkpoint_unreadable kind=%s", kind, exc_info=True)
        return None

    def remember(self, kind: str, key: str, path: Path, checksum: str) -> None:
        folder = self._folder(kind)
        target = folder / f"{self._prefix(key)}-{checksum}.json.gz"
        try:
            folder.mkdir(mode=0o700, parents=True, exist_ok=True)
            with atomic_target(target) as partial:
                copyfile(path, partial)
            others = sorted(
                (item for item in folder.glob("*.json.gz") if item != target),
                key=lambda item: item.stat().st_mtime,
                reverse=True,
            )
            for expired in others[_KEEP[kind] - 1 :]:
                expired.unlink(missing_ok=True)
        except OSError:
            _LOG.warning("impact_checkpoint_not_saved kind=%s", kind, exc_info=True)
