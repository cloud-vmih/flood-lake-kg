"""Immutable worklist artifacts, bounded paging, and recoverable checkpoints."""

import json
from pathlib import Path

import pytest

from flashflood_data.pipelines.weather_ingest import repair_worklist


def store(tmp_path):
    return repair_worklist.RepairWorklistStore(tmp_path / "worklist-v1")


def segment(items, total=None):
    return {
        "items": [{"work_id": str(i)} for i in items],
        "total_windows": len(items) if total is None else total,
        "complete_windows": 0,
    }


def manifest(s, parts):
    refs = []
    for index, payload in enumerate(parts):
        uri = s.write_segment(0, index, payload)
        doc = s.read_artifact(uri)
        refs.append(
            {
                "uri": uri,
                "checksum": doc["checksum"],
                "total_windows": payload["total_windows"],
                "complete_windows": payload["complete_windows"],
                "pending_items": len(payload["items"]),
            }
        )
    return s.finalize(
        0,
        {
            "segments": refs,
            "total_windows": sum(p["total_windows"] for p in parts),
            "complete_windows": 0,
            "pending_items": sum(len(p["items"]) for p in parts),
        },
    )


def test_canonical_checksum_replay_and_immutable_conflict(tmp_path):
    s = store(tmp_path)
    uri = s.write_segment(0, 0, {"items": [], "b": 2, "a": 1})
    assert s.write_segment(0, 0, {"a": 1, "b": 2, "items": []}) == uri
    assert s.read_artifact(uri)["checksum"] == repair_worklist.checksum(
        {"a": 1, "b": 2, "items": []}
    )
    with pytest.raises(ValueError, match="immutable"):
        s.write_segment(0, 0, {"items": [1]})


def test_bounded_batch_paging_opens_only_intersecting_segments(tmp_path, monkeypatch):
    s = store(tmp_path)
    uri = manifest(s, [segment(range(168)), segment(range(168, 336)), segment(range(336, 400))])
    seen = []
    read = s.read_artifact

    def tracked(path):
        seen.append(str(path))
        return read(path)

    monkeypatch.setattr(s, "read_artifact", tracked)
    assert [i["work_id"] for i in s.read_batch(uri, 168, 168)] == [str(i) for i in range(168, 336)]
    assert not any("segments/000000" in p or "segments/000002" in p for p in seen)
    assert s.read_batch(uri, 400, 168) == []


@pytest.mark.parametrize("path", ["../escape.json", "/etc/passwd"])
def test_rejects_untrusted_paths(tmp_path, path):
    with pytest.raises(ValueError, match="path"):
        store(tmp_path).read_artifact(path)


def test_manifest_never_ready_with_missing_or_corrupt_segment(tmp_path):
    s = store(tmp_path)
    uri = manifest(s, [segment(range(2))])
    path = Path(uri)
    doc = s.read_artifact(uri)
    part = Path(doc["payload"]["segments"][0]["uri"])
    part.write_text('{"payload":{},"checksum":"bad"}')
    with pytest.raises(ValueError, match="checksum"):
        s.read_batch(uri, 0, 1)
    payload = doc["payload"]
    payload["segments"][0]["uri"] = "generation-000001/segments/000000.json"
    with pytest.raises((ValueError, FileNotFoundError)):
        s.finalize(1, payload)
    assert path.exists()
    assert not (s.root / "generation-000001/manifest.json").exists()


def test_finalize_validates_counts_and_duplicate_work_ids(tmp_path):
    s = store(tmp_path)
    with pytest.raises(ValueError, match="counter"):
        manifest(s, [segment(range(2), total=0)])
    s = repair_worklist.RepairWorklistStore(tmp_path / "other")
    with pytest.raises(ValueError, match="duplicate"):
        manifest(s, [segment([1]), segment([1])])


def test_receipt_is_immutable_and_checkpoint_atomically_replaced(tmp_path):
    s = store(tmp_path)
    assert s.write_receipt(3, {"proof": "one"}) == s.write_receipt(3, {"proof": "one"})
    with pytest.raises(ValueError, match="immutable"):
        s.write_receipt(3, {"proof": "two"})
    s.write_build_state(0, {"next_segment": 1})
    s.write_build_state(0, {"next_segment": 2})
    assert s.read_build_state(0) == {"next_segment": 2}
    assert json.loads((s.root / "generation-000000/build-state.json").read_text())["checksum"]
