"""Opt-in queue execution, evidence receipts, crash replay, and migration."""

import json
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta

import pytest

from flashflood_data.pipelines.weather_ingest.coverage_repair import read_repair_plan
from flashflood_data.pipelines.weather_ingest.repair_campaign import RepairCampaign
from tests.unit.pipelines.weather_ingest.test_repair_campaign import Runtime, plan


class WorklistRuntime(Runtime):
    def __init__(self, path, hours=2):
        super().__init__(path, hours=hours)
        self.sessions = []
        self.active_snapshots = None
        self.proof_ids = True
        self.report_hook = None

    @contextmanager
    def repair_discovery_session(self, snapshot_refs=None):
        if self.active_snapshots is not None:
            yield self.active_snapshots
            return
        refs = snapshot_refs or {"inventory": len(self.sessions) + 1, "bronze": 10}
        self.sessions.append(refs)
        self.active_snapshots = refs
        try:
            yield refs
        finally:
            self.active_snapshots = None

    def repair_inventory_windows(self, *, start, end):
        return [
            [
                "gauge_standard",
                (start + timedelta(hours=h)).isoformat(),
                (start + timedelta(hours=h + 1)).isoformat(),
            ]
            for h in range(self.hours)
        ]

    def coverage_repair_report(
        self,
        *,
        metadata_only=False,
        candidate_object_ids=None,
        eligible_logical_identities=None,
        **kwargs,
    ):
        if not metadata_only:
            assert candidate_object_ids is not None, "execution lookup must be bounded"
        document = super().coverage_repair_report(**kwargs)
        document["payload"]["input_snapshots"] = self.active_snapshots or {"bronze": 99}
        document["payload"]["candidate_object_ids"] = [
            i["object_id"] for i in document["payload"]["items"]
        ]
        if self.report_hook:
            self.report_hook(document)
        return document

    def _coverage_repair_plan(self, **kwargs):
        result = super()._coverage_repair_plan(**kwargs)
        document = read_repair_plan(__import__("pathlib").Path(kwargs["repair_plan_uri"]))
        if not result["repair_reparse_object_ids"]:
            result["confirmed_object_ids"] = (
                [i["object_id"] for i in document["payload"]["items"]] if self.proof_ids else []
            )
            result["input_snapshots"] = {"bronze": 99, "lineage": 12, "runs": 13}
        return result


def begin(c, hours=2, limit=168, strategy="worklist-v1"):
    return c.start_repair_campaign(
        start=datetime(2020, 1, 1, tzinfo=UTC),
        end=datetime(2020, 1, 1, tzinfo=UTC) + timedelta(hours=hours),
        limit=limit,
        strategy=strategy,
    )


def test_worklist_three_batches_no_rediscovery_until_reconcile(tmp_path):
    runtime = WorklistRuntime(tmp_path, hours=1000)
    runtime.done.update(range(600))
    c = RepairCampaign(runtime)
    first = begin(c, hours=1000)
    assert first["execution_mode"] == "worklist_v1"
    assert [len(call["eligible_windows"]) for call in runtime.audit_calls] == [500, 500, 168]
    assert len(runtime.sessions) == 1
    state = c._read()
    manifest_uri = state["worklist_manifest_uri"]
    original = __import__("pathlib").Path(manifest_uri).read_bytes()
    counts = []
    result = first
    for sequence, ids in enumerate((range(600, 768), range(768, 936), range(936, 1000))):
        artifact = read_repair_plan(c._path(first["campaign_id"], sequence))
        counts.append(len(artifact["payload"]["items"]))
        assert len(artifact["payload"]["candidate_object_ids"]) == len(ids)
        batch = c.repair_campaign_plan(
            campaign_id=first["campaign_id"], batch_sequence=sequence, run_id="r", grid=runtime.grid
        )
        runtime.done.update(ids)
        result = c.continue_repair_campaign(batch, run_id="r")
        assert c.continue_repair_campaign(batch, run_id="r") == result
        assert len(runtime.sessions) == (2 if sequence == 2 else 1)
    assert counts == [168, 168, 64]
    assert result["status"] == "completed"
    assert c._read()["next_item_offset"] == 0  # Empty reconciliation generation.
    assert __import__("pathlib").Path(manifest_uri).read_bytes() == original


def test_worklist_receipt_before_offset_survives_crash_without_reproof(tmp_path):
    runtime = WorklistRuntime(tmp_path)
    c = RepairCampaign(runtime)
    first = begin(c, limit=1)
    batch = plan(c, first)
    runtime.done.add(0)
    save = c._save

    def crash(state):
        if state.get("next_item_offset") == 1:
            raise KeyboardInterrupt("after receipt")
        save(state)

    c._save = crash
    with pytest.raises(KeyboardInterrupt):
        c.continue_repair_campaign(batch, run_id="r")
    count = len(runtime.proof_calls)
    runtime.proof_ids = False
    resumed = RepairCampaign(runtime)
    result = resumed.continue_repair_campaign(batch, run_id="r")
    assert result["trigger"]
    assert len(runtime.proof_calls) == count
    assert resumed._read()["next_item_offset"] == 1


def test_unknown_or_missing_window_evidence_blocks_preparation(tmp_path):
    runtime = WorklistRuntime(tmp_path)
    runtime.omitted.add(0)
    c = RepairCampaign(runtime)
    with pytest.raises(ValueError, match="evidence"):
        begin(c)
    assert c._read()["status"] == "blocked"
    assert not (
        c.root / c._read()["campaign_id"] / "worklist-v1/generation-000000/manifest.json"
    ).exists()


def test_no_receipt_without_publication_ids_or_with_incomplete_proof(tmp_path):
    runtime = WorklistRuntime(tmp_path)
    c = RepairCampaign(runtime)
    first = begin(c, limit=1)
    batch = plan(c, first)
    with pytest.raises(ValueError, match="progress"):
        c.continue_repair_campaign(batch, run_id="r")
    assert c._read()["next_item_offset"] == 0
    runtime.done.add(0)
    runtime.proof_ids = False
    with pytest.raises(ValueError, match="proof|object"):
        c.continue_repair_campaign(batch, run_id="r")
    assert c._read()["next_item_offset"] == 0
    runtime.proof_ids = True
    assert c.continue_repair_campaign(batch, run_id="r")["trigger"]


def test_reconciliation_new_generation_only_contains_regressed_window(tmp_path):
    runtime = WorklistRuntime(tmp_path, hours=3)
    runtime.done.add(0)
    c = RepairCampaign(runtime)
    first = begin(c, hours=3)
    batch = plan(c, first)
    runtime.done.update({1, 2})
    runtime.done.remove(0)
    result = c.continue_repair_campaign(batch, run_id="r")
    assert result["trigger"]
    assert c._read()["generation"] == 1
    document = read_repair_plan(c._path(first["campaign_id"], 1))
    assert [i["object_id"] for i in document["payload"]["items"]] == ["0"]
    assert len(runtime.sessions) == 2


def test_empty_initial_inventory_completes_without_report(tmp_path):
    runtime = WorklistRuntime(tmp_path, hours=0)
    c = RepairCampaign(runtime)
    result = begin(c)
    assert result["status"] == "completed"
    assert runtime.audit_calls == []


def test_preparation_segment_before_checkpoint_replays_same_snapshots(tmp_path, monkeypatch):
    from flashflood_data.pipelines.weather_ingest.repair_worklist import RepairWorklistStore

    runtime = WorklistRuntime(tmp_path, hours=1000)
    c = RepairCampaign(runtime)
    write = RepairWorklistStore.write_build_state

    def crash(self, generation, payload):
        if payload.get("next_segment") == 1:
            raise KeyboardInterrupt("after segment")
        return write(self, generation, payload)

    monkeypatch.setattr(RepairWorklistStore, "write_build_state", crash)
    with pytest.raises(KeyboardInterrupt):
        begin(c, hours=1000)
    monkeypatch.setattr(RepairWorklistStore, "write_build_state", write)
    assert begin(RepairCampaign(runtime), hours=1000)["status"] == "active"
    assert runtime.sessions[0] == runtime.sessions[1]


def test_multiple_logical_groups_same_window_are_not_truncated_or_merged(tmp_path):
    runtime = WorklistRuntime(tmp_path, hours=1)

    def extra(document):
        item = document["payload"]["items"][0].copy()
        item.update(object_id="another", product="another", variables=["rain"])
        document["payload"]["items"].append(item)

    runtime.report_hook = extra
    c = RepairCampaign(runtime)
    first = begin(c, hours=1, limit=1)
    manifest = json.loads(
        __import__("pathlib").Path(c._read()["worklist_manifest_uri"]).read_bytes()
    )
    assert manifest["payload"]["pending_items"] == 2
    artifact = read_repair_plan(c._path(first["campaign_id"], 0))
    assert len(artifact["payload"]["items"]) == 1


def test_explicit_migration_preserves_prepared_legacy_plan_and_limit(tmp_path):
    runtime = WorklistRuntime(tmp_path, hours=3)
    # Legacy report does not request metadata-only.
    report = runtime.coverage_repair_report
    runtime.coverage_repair_report = lambda **kwargs: Runtime.coverage_repair_report(
        runtime, **kwargs
    )
    c = RepairCampaign(runtime)
    first = begin(c, hours=3, limit=1, strategy=None)
    artifact = c._path(first["campaign_id"], 0).read_bytes()
    runtime.coverage_repair_report = report
    assert c.request_worklist_migration(campaign_id=first["campaign_id"])["migration_pending"]
    assert c._path(first["campaign_id"], 0).read_bytes() == artifact
    assert c._read().get("execution_mode") != "worklist_v1"
    c.configure_next_batch(limit=168)
    batch = plan(c, first)
    runtime.done.add(0)
    child = c.continue_repair_campaign(batch, run_id="r")
    assert child["conf"]["object_limit"] == 168
    assert c._read()["execution_mode"] == "worklist_v1"
    assert c._read()["limit"] == 1
    assert c._path(first["campaign_id"], 0).read_bytes() == artifact
    marker = json.loads(
        (c.root / first["campaign_id"] / "worklist-v1/migration.json").read_bytes()
    )["payload"]
    assert marker["original_limit"] == 1 and marker["old_sequence"] == 0
    assert marker["old_plan_checksum"] == json.loads(artifact)["checksum"]


def test_unfrozen_inventory_failure_retries_discovery_instead_of_empty_complete(tmp_path):
    runtime = WorklistRuntime(tmp_path)
    inventory = runtime.inventory.available_objects
    runtime.inventory.available_objects = lambda _: (_ for _ in ()).throw(
        ValueError("inventory unavailable")
    )
    c = RepairCampaign(runtime)
    with pytest.raises(ValueError, match="inventory unavailable"):
        begin(c)
    assert not c._read()["inventory_frozen"]
    runtime.inventory.available_objects = inventory
    assert begin(RepairCampaign(runtime))["status"] == "active"
    assert len(c._read()["windows"]) == 2


@pytest.mark.parametrize("migrate", [False, True])
def test_failed_successor_publication_replays_predecessor_state(tmp_path, migrate):
    runtime = WorklistRuntime(tmp_path, hours=3)
    c = RepairCampaign(runtime)
    report = runtime.coverage_repair_report
    if migrate:
        runtime.coverage_repair_report = lambda **kwargs: Runtime.coverage_repair_report(
            runtime, **kwargs
        )
    first = begin(c, hours=3, strategy=None if migrate else "worklist-v1")
    runtime.coverage_repair_report = report
    if migrate:
        c.request_worklist_migration()
    batch = plan(c, first)
    runtime.done.update({0, 1, 2})
    if not migrate:
        runtime.done.remove(0)
        # The first batch still requires 0. Complete proof then regress before reconciliation.
        runtime.done.add(0)
        original = runtime._coverage_repair_plan

        def regress(**kwargs):
            result = original(**kwargs)
            runtime.done.remove(0)
            return result

        runtime._coverage_repair_plan = regress
    publish = c._publish_worklist_plan
    c._publish_worklist_plan = lambda *args: (_ for _ in ()).throw(
        ValueError("publication interrupted")
    )
    with pytest.raises(ValueError, match="publication interrupted"):
        c.continue_repair_campaign(batch, run_id="r")
    assert c._read()["sequence"] == 0
    if migrate:
        assert c._read().get("execution_mode") != "worklist_v1"
    else:
        assert c._read()["generation"] == 0
    c._publish_worklist_plan = publish
    assert c.continue_repair_campaign(batch, run_id="r")["status"] in {"active", "completed"}


def test_batch_resolution_can_reuse_raw_instead_of_metadata_fetch_hint(tmp_path):
    runtime = WorklistRuntime(tmp_path, hours=1)
    original = runtime.coverage_repair_report

    def report(*, metadata_only=False, **kwargs):
        document = original(metadata_only=metadata_only, **kwargs)
        document["payload"]["items"][0]["action"] = (
            "fetch_provider" if metadata_only else "reparse_raw"
        )
        return document

    runtime.coverage_repair_report = report
    c = RepairCampaign(runtime)
    first = begin(c, hours=1)
    artifact = read_repair_plan(c._path(first["campaign_id"], 0))
    assert artifact["payload"]["items"][0]["action"] == "reparse_raw"


def test_corrupt_checkpoint_cannot_finalize_partial_original_scope(tmp_path):
    from flashflood_data.pipelines.weather_ingest.repair_worklist import RepairWorklistStore

    runtime = WorklistRuntime(tmp_path, hours=1000)
    c = RepairCampaign(runtime)
    first = begin(c, hours=1000)
    state = c._read()
    # Represent an interrupted future reconciliation with an invalid checkpoint;
    # checksums alone do not prove every original window was audited.
    store = RepairWorklistStore(c.root / first["campaign_id"] / "worklist-v1")
    build = store.read_build_state(0)
    build["identity"] = c._worklist_identity(state, 1)
    build["segments"] = []
    build.update(next_segment=2, total_windows=0, complete_windows=0, pending_items=0)
    store.write_build_state(1, build)
    with pytest.raises(ValueError, match="scope|counter|checkpoint"):
        c._prepare_worklist(state, 1, runtime.grid)
    assert not __import__("pathlib").Path(store.manifest_uri(1)).exists()


def test_migration_marker_before_control_switch_replays_without_mutation(tmp_path, monkeypatch):
    from flashflood_data.pipelines.weather_ingest.repair_worklist import RepairWorklistStore

    runtime = WorklistRuntime(tmp_path, hours=3)
    report = runtime.coverage_repair_report
    runtime.coverage_repair_report = lambda **kwargs: Runtime.coverage_repair_report(
        runtime, **kwargs
    )
    c = RepairCampaign(runtime)
    first = begin(c, hours=3, limit=1, strategy=None)
    runtime.coverage_repair_report = report
    c.request_worklist_migration()
    batch = plan(c, first)
    runtime.done.add(0)
    write = RepairWorklistStore.write_migration

    def crash(self, payload):
        write(self, payload)
        raise KeyboardInterrupt("marker persisted")

    monkeypatch.setattr(RepairWorklistStore, "write_migration", crash)
    with pytest.raises(KeyboardInterrupt):
        c.continue_repair_campaign(batch, run_id="r")
    assert c._read().get("execution_mode") != "worklist_v1"
    monkeypatch.setattr(RepairWorklistStore, "write_migration", write)
    calls = len(runtime.proof_calls)
    child = RepairCampaign(runtime).continue_repair_campaign(batch, run_id="r")
    assert child["trigger"]
    assert len(runtime.proof_calls) == calls


def test_generation_successor_artifact_before_control_save_replays_exactly(tmp_path):
    runtime = WorklistRuntime(tmp_path)
    c = RepairCampaign(runtime)
    first = begin(c)
    batch = plan(c, first)
    runtime.done.update({0, 1})
    save = c._save

    def crash(state):
        if state["sequence"] == 1:
            raise KeyboardInterrupt("after successor")
        save(state)

    c._save = crash
    with pytest.raises(KeyboardInterrupt):
        c.continue_repair_campaign(batch, run_id="r")
    artifact = c._path(first["campaign_id"], 1).read_bytes()
    sessions = len(runtime.sessions)
    result = RepairCampaign(runtime).continue_repair_campaign(batch, run_id="r")
    assert result["status"] == "completed"
    assert len(runtime.sessions) == sessions
    assert c._path(first["campaign_id"], 1).read_bytes() == artifact


def test_fresh_revision_complete_still_requires_receipt_current_proof(tmp_path):
    runtime = WorklistRuntime(tmp_path, hours=1)
    original = runtime.coverage_repair_report

    def complete_in_batch(*, metadata_only=False, **kwargs):
        if not metadata_only:
            runtime.done.add(0)
        return original(metadata_only=metadata_only, **kwargs)

    runtime.coverage_repair_report = complete_in_batch
    c = RepairCampaign(runtime)
    first = begin(c, hours=1)
    batch = plan(c, first)
    assert not batch["missing"] and not batch["repair_reparse_object_ids"]
    assert c._read()["next_item_offset"] == 0
    assert c.continue_repair_campaign(batch, run_id="r")["status"] == "completed"


def test_crash_before_first_checkpoint_reuses_frozen_inventory_snapshots(tmp_path, monkeypatch):
    from flashflood_data.pipelines.weather_ingest.repair_worklist import RepairWorklistStore

    runtime = WorklistRuntime(tmp_path)
    c = RepairCampaign(runtime)
    write = RepairWorklistStore.write_build_state
    monkeypatch.setattr(
        RepairWorklistStore,
        "write_build_state",
        lambda *args: (_ for _ in ()).throw(KeyboardInterrupt("before checkpoint")),
    )
    with pytest.raises(KeyboardInterrupt):
        begin(c)
    assert c._read()["inventory_frozen"]
    monkeypatch.setattr(RepairWorklistStore, "write_build_state", write)
    assert begin(RepairCampaign(runtime))["status"] == "active"
    assert runtime.sessions[0] == runtime.sessions[1]


def test_migration_without_actual_published_object_ids_does_not_switch(tmp_path):
    runtime = WorklistRuntime(tmp_path)
    report = runtime.coverage_repair_report
    runtime.coverage_repair_report = lambda **kwargs: Runtime.coverage_repair_report(
        runtime, **kwargs
    )
    c = RepairCampaign(runtime)
    first = begin(c, strategy=None, limit=1)
    runtime.coverage_repair_report = report
    c.request_worklist_migration()
    batch = plan(c, first)
    runtime.done.add(0)
    runtime.proof_ids = False
    with pytest.raises(ValueError, match="published object|proof"):
        c.continue_repair_campaign(batch, run_id="r")
    assert c._read().get("execution_mode") != "worklist_v1"
