from pathlib import Path
from shutil import copyfile

import pytest

from flashflood_data.pipelines.gold_impact.runtime import ImpactArtifacts


class _FileStore:
    def __init__(self, root):
        self.root = root

    def exists(self, key):
        return (self.root / key).is_file()

    def sha256(self, key):
        from hashlib import sha256

        return sha256((self.root / key).read_bytes()).hexdigest()

    def upload(self, path, key, metadata):
        target = self.root / key
        target.parent.mkdir(parents=True, exist_ok=True)
        copyfile(path, target)

    def download(self, key, path):
        copyfile(self.root / key, path)


def test_impact_stage_reuses_checksum_and_rejects_tampered_bytes(tmp_path: Path):
    artifacts = ImpactArtifacts(_FileStore(tmp_path))
    document = {"outputs": {"gold.basin_impact": [{"basin_id": "17"}]}}
    first = artifacts.write("risk-release-example", "computed", document)
    assert artifacts.write("risk-release-example", "computed", document) == first
    assert artifacts.read(first, "computed") == document
    with pytest.raises(ValueError, match="match its stage"):
        artifacts.read(first, "plan")
    (tmp_path / first["artifact_key"]).write_bytes(b"corrupt")
    with pytest.raises(ValueError, match="checksum"):
        artifacts.read(first, "computed")
