from pathlib import Path
from shutil import copyfile

import pytest

from flashflood_data.pipelines.gold_impact.artifacts import ImpactArtifacts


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


class _TransientStore(_FileStore):
    def __init__(self, root, failures, error):
        super().__init__(root)
        self.failures = failures
        self.error = error
        self.uploads = 0

    def exists(self, key):
        if "/computed-" in key and self.failures:
            self.failures -= 1
            raise self.error
        return super().exists(key)

    def upload(self, path, key, metadata):
        self.uploads += 1
        super().upload(path, key, metadata)


def test_retry_preserves_computed_file_when_minio_is_unavailable(tmp_path, monkeypatch):
    from types import SimpleNamespace

    from flashflood_data.pipelines.gold_impact import artifacts
    from flashflood_data.pipelines.gold_impact.checkpoints import ImpactCheckpoints
    from flashflood_data.pipelines.gold_impact.runtime import ImpactRuntime

    monkeypatch.setattr(artifacts, "sleep", lambda _seconds: None)
    store = _TransientStore(tmp_path, 3, TimeoutError("curlCode: 28 timed out"))
    cache_root = tmp_path / "cache"
    first = ImpactRuntime(None, None, store, None, checkpoints=ImpactCheckpoints(cache_root))
    plan = SimpleNamespace(release_id="risk-release-retry", graph_version="kg-current")
    ref = {"sha256": "a" * 64}
    monkeypatch.setattr(
        first, "calculate", lambda *_: ({"table": [{"basin_id": "42"}]}, {"coverage": 1})
    )

    with pytest.raises(TimeoutError):
        first._computed_artifact(ref, plan, {})

    inputs = SimpleNamespace(
        repository=SimpleNamespace(get=lambda *_args, **_kwargs: {"status": "READY"})
    )
    second = ImpactRuntime(inputs, None, store, None, checkpoints=ImpactCheckpoints(cache_root))

    def must_not_recompute(*_):
        pytest.fail("a transport retry must use the finished calculation")

    monkeypatch.setattr(second, "calculate", must_not_recompute)
    output = second._computed_artifact(ref, plan, {})
    assert first.artifacts.read(output, "computed")["outputs"]["table"][0]["basin_id"] == "42"
    assert store.uploads == 1


def test_retry_does_not_swallow_permanent_or_checksum_failures(tmp_path):
    store = _TransientStore(tmp_path, 3, PermissionError("AccessDenied"))
    with pytest.raises(PermissionError):
        ImpactArtifacts(store).write("risk-release-access-denied", "computed", {"ok": True})
    assert store.failures == 2
    assert store.uploads == 0


def test_road_context_cache_keys_pin_graph_snapshot_and_edges(tmp_path):
    from types import SimpleNamespace

    from flashflood_data.pipelines.gold_impact.checkpoints import ImpactCheckpoints
    from flashflood_data.pipelines.gold_impact.runtime import ImpactRuntime

    class Graph:
        def __init__(self):
            self.calls = []

        def road_context(self, version, ids, *, road_version):
            self.calls.append((version, tuple(ids), road_version))
            return [
                {
                    "road": {"road_edge_id": edge, "has_uncovered_length": False},
                    "basin_refs": [{"basin_id": "179", "evidence_id": "original"}],
                }
                for edge in ids
            ]

    kg = Graph()
    runtime = ImpactRuntime(
        SimpleNamespace(repository=kg),
        None,
        _FileStore(tmp_path),
        SimpleNamespace(kg_batch_size=1),
        checkpoints=ImpactCheckpoints(tmp_path / "cache"),
    )
    plan = SimpleNamespace(graph_version="kg-a", road_version="road-s")
    first = runtime._road_context(plan, 100, ["a", "b"])
    assert runtime._road_context(plan, 100, ["a", "b"]) == first
    assert len(kg.calls) == 2
    assert runtime._road_context(plan, 100, ["c"])[0]["road"]["road_edge_id"] == "c"
    assert runtime._road_context(plan, 101, ["a", "b"]) == first
    assert len(kg.calls) == 5
    plan.graph_version = "kg-b"
    assert runtime._road_context(plan, 101, ["a", "b"]) == first
    assert len(kg.calls) == 7

    newest = max(
        (tmp_path / "cache/v1/road_context").glob("*.json.gz"), key=lambda p: p.stat().st_mtime_ns
    )
    newest.write_bytes(b"corrupt")
    assert runtime._road_context(plan, 101, ["a", "b"]) == first
    assert len(kg.calls) == 9
