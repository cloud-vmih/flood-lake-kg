"""Durable campaign boundaries, independent of Iceberg and Airflow."""

import json
from datetime import UTC, datetime, timedelta
from itertools import pairwise
from types import SimpleNamespace

import pytest

from flashflood_data.pipelines.weather_ingest.config import load_weather_config
from flashflood_data.pipelines.weather_ingest.coverage_repair import (
    CoverageRepairItem,
    repair_plan_document,
)
from flashflood_data.pipelines.weather_ingest.grids import GridDefinition, GridRegistration
from flashflood_data.pipelines.weather_ingest.repair_campaign import (
    RepairCampaign,
    RepairCampaignActive,
)


class Runtime:
    pipeline_id = "gsmap:v8:gsmap:gauge_standard"

    def __init__(self, path, hours=2):
        self.settings = SimpleNamespace(staging_root=path)
        self.config = load_weather_config("config/pipelines/weather/gsmap_standard.yaml")
        definition = GridDefinition.create(
            source_id="gsmap",
            resolution_x=1.0,
            resolution_y=1.0,
            north=1.0,
            west=0.0,
            width=1,
            height=1,
        )
        self.grid = GridRegistration(
            definition.source_grid_version, "scope", {"row=0,col=0": 0}, definition
        )
        start = datetime(2020, 1, 1, tzinfo=UTC)
        self.inventory = SimpleNamespace(
            available_objects=lambda _: [
                SimpleNamespace(
                    selection_json=json.dumps(
                        {
                            "stream_id": "gauge_standard",
                            "window_start": (start + timedelta(hours=h)).isoformat(),
                            "window_end": (start + timedelta(hours=h + 1)).isoformat(),
                        }
                    )
                )
                for h in range(hours)
            ]
        )
        self.hours = hours
        self.done = set()
        self.fail = False
        self.audit_calls = []
        self.proof_calls = []
        self.omitted = set()

    def read_source_grid(self):
        return self.grid

    def coverage_repair_report(
        self, *, start, end, limit, grid, eligible_windows, enrichment_limit=None
    ):
        if self.fail:
            raise ValueError("audit unavailable")
        self.audit_calls.append(
            {
                "start": start,
                "end": end,
                "limit": limit,
                "eligible_windows": eligible_windows,
                "enrichment_limit": enrichment_limit,
            }
        )
        items = []
        eligible = {tuple(window) for window in eligible_windows}
        origin = datetime(2020, 1, 1, tzinfo=UTC)
        for hour in range(self.hours):
            lower = origin + timedelta(hours=hour)
            upper = lower + timedelta(hours=1)
            if not (start <= lower < upper <= end):
                continue
            if ("gauge_standard", lower.isoformat(), upper.isoformat()) not in eligible:
                continue
            if hour in self.omitted:
                continue
            items.append(
                CoverageRepairItem(
                    "gsmap",
                    "gauge_standard",
                    str(hour),
                    str(hour),
                    lower,
                    lower + timedelta(hours=1),
                    grid.cell_selection_digest,
                    (),
                    "skip_complete" if hour in self.done else "reparse_raw",
                )
            )
        actions = [i for i in items if i.action != "skip_complete"][:limit]
        return repair_plan_document(
            [i for i in items if i.action == "skip_complete"] + actions, grid, source_id="gsmap"
        )

    def _coverage_repair_plan(self, **kwargs):
        from pathlib import Path

        from flashflood_data.pipelines.weather_ingest.coverage_repair import read_repair_plan

        self.proof_calls.append(kwargs)
        doc = read_repair_plan(Path(kwargs["repair_plan_uri"]))
        pending = [
            i["object_id"]
            for i in doc["payload"]["items"]
            if i["action"] != "skip_complete" and int(i["object_id"]) not in self.done
        ]
        return {"missing": [], "repair_reparse_object_ids": pending, "repair_object_ids": pending}


def start(c):
    return c.start_repair_campaign(
        start=datetime(2020, 1, 1, tzinfo=UTC), end=datetime(2020, 1, 1, 2, tzinfo=UTC), limit=1
    )


def plan(c, first):
    return c.repair_campaign_plan(
        campaign_id=first["campaign_id"],
        batch_sequence=first["conf"]["batch_sequence"],
        run_id="parent",
        grid=c.runtime.grid,
    )


def test_durable_successor_retry_and_completion(tmp_path):
    runtime = Runtime(tmp_path, hours=169)
    c = RepairCampaign(runtime)
    first = begin(c, hours=169)
    batch = plan(c, first)
    runtime.done.update(range(168))
    child = c.continue_repair_campaign(batch, run_id="parent")
    assert child["trigger"] and child["trigger_run_id"].endswith("000001")
    resumed = RepairCampaign(runtime)
    assert resumed.continue_repair_campaign(batch, run_id="parent") == child
    assert begin(resumed, hours=169)["conf"] == child["conf"]
    next_plan = resumed.repair_campaign_plan(
        campaign_id=first["campaign_id"], batch_sequence=1, run_id="child", grid=runtime.grid
    )
    runtime.done.add(168)
    assert resumed.continue_repair_campaign(next_plan, run_id="child") == {
        "trigger": False,
        "trigger_run_id": None,
        "conf": None,
        "status": "completed",
    }


def test_no_progress_blocks_and_conflicting_request_rejected(tmp_path):
    c = RepairCampaign(Runtime(tmp_path))
    first = start(c)
    with pytest.raises(RepairCampaignActive):
        c.assert_no_active_repair_campaign()
    with pytest.raises(RepairCampaignActive) as conflict:
        c.start_repair_campaign(
            start=datetime(2021, 1, 1, tzinfo=UTC), end=datetime(2021, 1, 2, tzinfo=UTC), limit=1
        )
    assert conflict.value.campaign["campaign_id"] == first["campaign_id"]
    assert conflict.value.campaign["limit"] == 1
    assert "windows" not in conflict.value.campaign
    with pytest.raises(ValueError, match="progress"):
        c.continue_repair_campaign(plan(c, first), run_id="parent")
    assert start(c)["status"] == "blocked"


def test_unsafe_id_and_failed_audit(tmp_path):
    c = RepairCampaign(Runtime(tmp_path))
    with pytest.raises(ValueError):
        c.repair_campaign_plan(
            campaign_id="../bad", batch_sequence=0, run_id="p", grid=c.runtime.grid
        )
    c.runtime.fail = True
    with pytest.raises(ValueError, match="audit unavailable"):
        start(c)


def test_empty_scope_completes_without_trigger_and_new_explicit_start_reaudits(tmp_path):
    runtime = Runtime(tmp_path)
    runtime.done = {0, 1}
    c = RepairCampaign(runtime)
    first = start(c)
    assert first["status"] == "completed"
    assert first["conf"] is None
    assert first["trigger_run_id"] is None
    assert start(c)["campaign_id"] != first["campaign_id"]


def test_configuration_mismatch_and_failed_successor_audit_do_not_advance(tmp_path):
    runtime = Runtime(tmp_path)
    c = RepairCampaign(runtime)
    first = start(c)
    batch = plan(c, first)
    runtime.done.update({0, 1})
    runtime.fail = True
    with pytest.raises(ValueError, match="audit unavailable"):
        c.continue_repair_campaign(batch, run_id="parent")
    runtime.fail = False
    assert start(c)["conf"]["batch_sequence"] == 0
    runtime.config = runtime.config.model_copy(update={"parser_version": "changed"})
    with pytest.raises(ValueError, match="configuration mismatch"):
        c.continue_repair_campaign(batch, run_id="parent")


def test_concurrent_start_creates_single_campaign(tmp_path):
    from concurrent.futures import ThreadPoolExecutor

    runtime = Runtime(tmp_path)
    with ThreadPoolExecutor(max_workers=2) as executor:
        results = list(executor.map(lambda _: start(RepairCampaign(runtime)), range(2)))
    assert results[0] == results[1]


def test_limits_utc_and_sequences_are_strict(tmp_path):
    c = RepairCampaign(Runtime(tmp_path))
    for limit in [0, 169, True]:
        with pytest.raises(ValueError):
            c.start_repair_campaign(
                start=datetime(2020, 1, 1, tzinfo=UTC),
                end=datetime(2020, 1, 2, tzinfo=UTC),
                limit=limit,
            )
    with pytest.raises(ValueError, match="UTC"):
        c.start_repair_campaign(
            start=datetime(2020, 1, 1, tzinfo=UTC).replace(tzinfo=None),
            end=datetime(2020, 1, 2, tzinfo=UTC).replace(tzinfo=None),
            limit=1,
        )
    first = start(c)
    with pytest.raises(ValueError, match="sequence"):
        c.repair_campaign_plan(
            campaign_id=first["campaign_id"], batch_sequence=True, run_id="p", grid=c.runtime.grid
        )


def test_audit_cannot_expand_initial_inventory_scope(tmp_path):
    runtime = Runtime(tmp_path)
    c = RepairCampaign(runtime)
    first = start(c)
    batch = plan(c, first)
    runtime.done.update({0, 1})
    runtime.inventory = SimpleNamespace(available_objects=lambda _: [])
    report = runtime.coverage_repair_report
    seen = []

    def audit(**kwargs):
        seen.append(kwargs["eligible_windows"])
        return report(**kwargs)

    runtime.coverage_repair_report = audit
    assert c.continue_repair_campaign(batch, run_id="parent")["status"] == "completed"
    assert len(seen[-1]) == 2  # Frozen metadata survives inventory changes.
    assert all(datetime.fromisoformat(w[1]) >= datetime(2020, 1, 1, tzinfo=UTC) for w in seen[0])


def test_empty_inventory_is_a_clean_completed_audit(tmp_path):
    runtime = Runtime(tmp_path)
    runtime.inventory = SimpleNamespace(available_objects=lambda _: [])
    runtime.coverage_repair_report = lambda **kwargs: repair_plan_document(
        [], runtime.grid, source_id="gsmap"
    )
    assert start(RepairCampaign(runtime))["status"] == "completed"


def test_grid_mismatch_blocks_and_original_requirement_can_recover(tmp_path):
    from dataclasses import replace

    runtime = Runtime(tmp_path)
    c = RepairCampaign(runtime)
    first = start(c)
    original = runtime.grid
    runtime.grid = replace(original, scope_id="other-scope")
    with pytest.raises(ValueError, match="grid requirement mismatch"):
        plan(c, first)
    runtime.grid = original
    batch = plan(c, first)
    runtime.done.update({0, 1})
    assert c.continue_repair_campaign(batch, run_id="parent")["status"] == "completed"


def test_restart_after_all_complete_plan_before_control_save_completes(tmp_path):
    runtime = Runtime(tmp_path)
    runtime.done = {0, 1}
    c = RepairCampaign(runtime)
    original_save = c._save

    def crash(state):
        if state["status"] == "completed":
            raise KeyboardInterrupt("simulated process death")
        original_save(state)

    c._save = crash
    with pytest.raises(KeyboardInterrupt):
        start(c)
    resumed = start(RepairCampaign(runtime))
    assert resumed["status"] == "completed"
    assert resumed["conf"] is None
    assert resumed["trigger_run_id"] is None


@pytest.mark.parametrize("change_stream", [False, True])
def test_mutable_pipeline_identity_cannot_escape_active_control(tmp_path, change_stream):
    from pathlib import Path

    runtime = Runtime(tmp_path)
    runtime.config_path = Path("config/pipelines/weather/gsmap_standard.yaml")
    start(RepairCampaign(runtime))
    runtime.pipeline_id = "gsmap:v999:gsmap:new-stream"
    runtime.config = (
        load_weather_config("config/pipelines/weather/gsmap_now.yaml")
        if change_stream
        else runtime.config.model_copy(update={"source_version": "v999"})
    )
    resumed = RepairCampaign(runtime)
    with pytest.raises(RepairCampaignActive):
        resumed.assert_no_active_repair_campaign()
    with pytest.raises(ValueError, match="configuration mismatch"):
        start(resumed)


def test_era5_campaign_audits_windows_separately_until_first_repair(tmp_path):
    runtime = Runtime(tmp_path)
    runtime.config = load_weather_config("config/pipelines/weather/era5_land.yaml")
    calls = []

    def report(**kwargs):
        calls.append(kwargs)
        # First month already complete; second month needs source recovery.
        item = CoverageRepairItem(
            source_id="era5_land",
            stream_id="hourly_reanalysis",
            asset_id="asset",
            object_id="object",
            window_start=kwargs["start"],
            window_end=kwargs["end"],
            requirement_digest=runtime.grid.cell_selection_digest,
            missing_indices=() if kwargs["start"].month == 1 else (0,),
            action="skip_complete" if kwargs["start"].month == 1 else "fetch_provider",
        )
        return repair_plan_document([item], runtime.grid, source_id="era5_land")

    runtime.coverage_repair_report = report
    coordinator = RepairCampaign(runtime)
    state = {
        "campaign_id": "a" * 32,
        "start": "2020-01-01T00:00:00+00:00",
        "end": "2025-07-01T00:00:00+00:00",
        "limit": 1,
        "windows": [
            ["hourly_reanalysis", "2020-01-01T00:00:00+00:00", "2020-02-01T00:00:00+00:00"],
            ["hourly_reanalysis", "2020-02-01T00:00:00+00:00", "2020-03-01T00:00:00+00:00"],
            ["hourly_reanalysis", "2020-03-01T00:00:00+00:00", "2020-04-01T00:00:00+00:00"],
        ],
    }
    assert coordinator._audit(state, 0, runtime.grid)
    assert len(calls) == 2
    assert calls[0]["start"] == datetime(2020, 1, 1, tzinfo=UTC)
    assert calls[0]["end"] == datetime(2020, 2, 1, tzinfo=UTC)
    assert calls[1]["start"] == datetime(2020, 2, 1, tzinfo=UTC)
    assert calls[1]["end"] == datetime(2020, 3, 1, tzinfo=UTC)
    assert all(len(call["eligible_windows"]) == 1 for call in calls)
    saved = json.loads(coordinator._path(state["campaign_id"], 0).read_text())
    assert len(saved["payload"]["items"]) == 1
    assert saved["payload"]["items"][0]["action"] == "fetch_provider"


def begin(c, *, hours, limit=168):
    return c.start_repair_campaign(
        start=datetime(2020, 1, 1, tzinfo=UTC),
        end=datetime(2020, 1, 1, tzinfo=UTC) + timedelta(hours=hours),
        limit=limit,
    )


def test_gsmap_future_batches_use_168_and_audit_only_unverified_chunk(tmp_path):
    runtime = Runtime(tmp_path, hours=400)
    c = RepairCampaign(runtime)
    first = begin(c, hours=400, limit=24)
    original = c._path(first["campaign_id"], 0).read_bytes()
    c.configure_next_batch(limit=168)
    assert begin(c, hours=400, limit=24)["conf"]["object_limit"] == 24
    assert c._read()["limit"] == 24
    batch = plan(c, first)
    runtime.done.update(range(24))
    child = c.continue_repair_campaign(batch, run_id="parent")
    assert child["conf"]["object_limit"] == 168
    assert c._read()["audit_cursor"] == 24
    call = runtime.audit_calls[-1]
    assert len(call["eligible_windows"]) == 168
    assert call["start"] == datetime(2020, 1, 2, tzinfo=UTC)
    assert call["end"] == datetime(2020, 1, 9, tzinfo=UTC)
    assert [call["requested_limit"] for call in runtime.proof_calls] == ["24", "24"]
    assert c._path(first["campaign_id"], 0).read_bytes() == original


def test_explicit_gsmap_start_limit_168_is_accepted(tmp_path):
    result = begin(RepairCampaign(Runtime(tmp_path)), hours=2, limit=168)
    assert result["conf"]["object_limit"] == 168


def test_mixed_chunk_complete_prefix_advances_without_reauditing_it(tmp_path):
    runtime = Runtime(tmp_path, hours=400)
    runtime.done.update(range(170))
    c = RepairCampaign(runtime)
    first = begin(c, hours=400)
    assert c._read()["audit_cursor"] == 168
    assert [len(call["eligible_windows"]) for call in runtime.audit_calls] == [168, 168]
    runtime.done.update(range(336))
    child = c.continue_repair_campaign(plan(c, first), run_id="parent")
    assert child["trigger"]
    assert c._read()["audit_cursor"] == 336
    assert len(runtime.audit_calls[-1]["eligible_windows"]) == 64


@pytest.mark.parametrize("omit", [0, 169])
def test_missing_window_evidence_blocks_instead_of_completing(tmp_path, omit):
    runtime = Runtime(tmp_path, hours=170)
    runtime.done.update(range(170))
    runtime.omitted.add(omit)
    c = RepairCampaign(runtime)
    with pytest.raises(ValueError, match="evidence"):
        begin(c, hours=170)
    assert c._read()["status"] == "blocked"


def test_final_reconciliation_reopens_earlier_dirty_window(tmp_path):
    runtime = Runtime(tmp_path, hours=170)
    c = RepairCampaign(runtime)
    first = begin(c, hours=170)
    runtime.done.update(range(168))
    c.continue_repair_campaign(plan(c, first), run_id="parent")
    batch = c.repair_campaign_plan(
        campaign_id=first["campaign_id"], batch_sequence=1, run_id="child", grid=runtime.grid
    )
    runtime.done.update({168, 169})
    runtime.done.remove(0)
    next_child = c.continue_repair_campaign(batch, run_id="child")
    assert next_child["trigger"]
    assert c._read()["audit_cursor"] == 0
    call = runtime.audit_calls[-1]
    assert len(call["eligible_windows"]) == 170
    assert call["start"] == datetime(2020, 1, 1, tzinfo=UTC)
    saved = json.loads(c._path(first["campaign_id"], 2).read_text())
    assert [
        item["object_id"] for item in saved["payload"]["items"] if item["action"] != "skip_complete"
    ] == ["0"]


def test_all_complete_campaign_requires_full_original_scope_proof(tmp_path):
    runtime = Runtime(tmp_path, hours=400)
    runtime.done.update(range(400))
    c = RepairCampaign(runtime)
    result = begin(c, hours=400)
    assert result["status"] == "completed"
    assert [len(call["eligible_windows"]) for call in runtime.audit_calls] == [168, 168, 64, 400]
    assert c._read()["audit_cursor"] == 400


def test_final_reconciliation_missing_inventory_blocks(tmp_path):
    runtime = Runtime(tmp_path, hours=170)
    c = RepairCampaign(runtime)
    first = begin(c, hours=170)
    runtime.done.update(range(168))
    c.continue_repair_campaign(plan(c, first), run_id="parent")
    runtime.done.update({168, 169})
    runtime.omitted.add(0)
    batch = c.repair_campaign_plan(
        campaign_id=first["campaign_id"], batch_sequence=1, run_id="child", grid=runtime.grid
    )
    with pytest.raises(ValueError, match="evidence"):
        c.continue_repair_campaign(batch, run_id="child")
    assert c._read()["status"] == "blocked"


def test_successor_plan_survives_crash_before_control_save(tmp_path):
    runtime = Runtime(tmp_path, hours=400)
    c = RepairCampaign(runtime)
    first = begin(c, hours=400)
    batch = plan(c, first)
    runtime.done.update(range(336))
    original_save = c._save

    def crash(state):
        if state["sequence"] == 1:
            raise KeyboardInterrupt("simulated process death")
        original_save(state)

    c._save = crash
    with pytest.raises(KeyboardInterrupt):
        c.continue_repair_campaign(batch, run_id="parent")
    artifact = c._path(first["campaign_id"], 1).read_bytes()
    calls = len(runtime.audit_calls)
    resumed = RepairCampaign(runtime)
    child = resumed.continue_repair_campaign(batch, run_id="parent")
    assert child["trigger"]
    assert resumed._read()["audit_cursor"] == 336
    assert len(runtime.audit_calls) == calls
    assert resumed._path(first["campaign_id"], 1).read_bytes() == artifact


@pytest.mark.parametrize("pinned_limit", [False, True])
def test_legacy_plan_limit_and_verified_prefix_migrate_without_mutation(tmp_path, pinned_limit):
    from hashlib import sha256

    from flashflood_data.pipelines.weather_ingest.coverage_repair import _canonical

    runtime = Runtime(tmp_path, hours=400)
    runtime.done.update(range(170))
    c = RepairCampaign(runtime)
    first = begin(c, hours=400, limit=24)
    state = c._read()
    state.pop("audit_cursor", None)
    original_report = runtime.coverage_repair_report(
        start=datetime(2020, 1, 1, tzinfo=UTC),
        end=datetime(2020, 1, 1, tzinfo=UTC) + timedelta(hours=400),
        limit=24,
        grid=runtime.grid,
        eligible_windows=state["windows"],
    )
    payload = original_report["payload"]
    payload.update(campaign_id=state["campaign_id"], batch_sequence=0)
    if pinned_limit:
        payload["object_limit"] = 24
    original_report["checksum"] = sha256(_canonical(payload)).hexdigest()
    c._path(state["campaign_id"], 0).write_bytes(_canonical(original_report))
    c._save(state)
    artifact = c._path(state["campaign_id"], 0).read_bytes()
    c.configure_next_batch(limit=168)
    assert begin(c, hours=400, limit=24)["conf"]["object_limit"] == 24
    batch = plan(c, first)
    runtime.done.update(range(194))
    child = c.continue_repair_campaign(batch, run_id="parent")
    assert runtime.proof_calls[-1]["requested_limit"] == "24"
    assert child["conf"]["object_limit"] == 168
    assert c._read()["limit"] == 24
    assert c._read()["audit_cursor"] == 194
    assert runtime.audit_calls[-1]["eligible_windows"][0] == state["windows"][194]
    assert c._path(state["campaign_id"], 0).read_bytes() == artifact


def test_explicit_small_request_keeps_small_batches_until_tuned(tmp_path):
    runtime = Runtime(tmp_path)
    c = RepairCampaign(runtime)
    first = start(c)
    assert first["conf"]["object_limit"] == 1
    assert len(runtime.audit_calls[0]["eligible_windows"]) == 1
    runtime.done.add(0)
    child = c.continue_repair_campaign(plan(c, first), run_id="parent")
    assert child["conf"]["object_limit"] == 1
    assert c._read()["audit_cursor"] == 1


def test_batch_tuning_is_validated_and_does_not_rewrite_request_or_plan(tmp_path):
    c = RepairCampaign(Runtime(tmp_path))
    with pytest.raises(ValueError, match="active"):
        c.configure_next_batch(limit=168)
    first = start(c)
    artifact = c._path(first["campaign_id"], 0).read_bytes()
    for limit in [0, 169, True]:
        with pytest.raises(ValueError):
            c.configure_next_batch(limit=limit)
    c.configure_next_batch(limit=168)
    assert c._read()["limit"] == 1
    assert c._read()["next_object_limit"] == 168
    assert c._path(first["campaign_id"], 0).read_bytes() == artifact


def test_tuning_cannot_modify_a_different_campaign(tmp_path):
    c = RepairCampaign(Runtime(tmp_path))
    first = start(c)
    with pytest.raises(ValueError, match="identity"):
        c.configure_next_batch(limit=168, campaign_id="b" * 32)
    assert "next_object_limit" not in c._read()
    c.configure_next_batch(limit=168, campaign_id=first["campaign_id"])
    assert c._read()["next_object_limit"] == 168


def test_bounded_audit_rejects_window_from_another_original_chunk(tmp_path):
    runtime = Runtime(tmp_path, hours=400)
    report = runtime.coverage_repair_report

    def outside(**kwargs):
        document = report(**kwargs)
        item = document["payload"]["items"][0].copy()
        item.update(
            object_id="outside",
            window_start="2020-01-09T08:00:00+00:00",
            window_end="2020-01-09T09:00:00+00:00",
        )
        document["payload"]["items"].append(item)
        return document

    runtime.coverage_repair_report = outside
    c = RepairCampaign(runtime)
    with pytest.raises(ValueError, match="scope"):
        begin(c, hours=400)
    assert c._read()["status"] == "blocked"


def test_final_reconciliation_caps_reopened_action_batch(tmp_path):
    runtime = Runtime(tmp_path, hours=400)
    runtime.done.update(range(400))
    report = runtime.coverage_repair_report

    def dirty_on_final(**kwargs):
        if len(kwargs["eligible_windows"]) == 400:
            runtime.done.clear()
        document = report(**kwargs)
        if len(kwargs["eligible_windows"]) == 400:
            document["payload"]["summary"] = {
                "audited_objects": 400,
                "logical_windows": 400,
                "complete_windows": 0,
                "planned_actions": 400,
            }
        return document

    runtime.coverage_repair_report = dirty_on_final
    c = RepairCampaign(runtime)
    first = begin(c, hours=400)
    assert first["status"] == "active"
    assert c._read()["audit_cursor"] == 0
    document = json.loads(c._path(first["campaign_id"], 0).read_text())
    assert len(document["payload"]["items"]) == 168
    assert document["payload"]["object_limit"] == 168
    assert runtime.audit_calls[-1]["limit"] == 400
    assert runtime.audit_calls[-1]["enrichment_limit"] == 168
    assert document["payload"]["summary"] == {
        "audited_objects": 400,
        "logical_windows": 168,
        "complete_windows": 0,
        "planned_actions": 168,
    }


def test_legacy_resume_does_not_advance_cursor_before_current_proof(tmp_path):
    from hashlib import sha256

    from flashflood_data.pipelines.weather_ingest.coverage_repair import _canonical

    runtime = Runtime(tmp_path, hours=200)
    runtime.done.update(range(10))
    c = RepairCampaign(runtime)
    first = begin(c, hours=200, limit=24)
    state = c._read()
    state.pop("audit_cursor", None)
    c._save(state)
    path = c._path(first["campaign_id"], 0)
    document = json.loads(path.read_text())
    document["payload"].pop("audit_cursor", None)
    document["checksum"] = sha256(_canonical(document["payload"])).hexdigest()
    path.write_bytes(_canonical(document))
    begin(c, hours=200, limit=24)
    assert c._read().get("audit_cursor", 0) == 0
    with pytest.raises(ValueError, match="progress"):
        c.continue_repair_campaign(plan(c, first), run_id="parent")
    assert c._read().get("audit_cursor", 0) == 0


def test_resume_rejects_incomplete_all_skip_artifact(tmp_path):
    from hashlib import sha256

    from flashflood_data.pipelines.weather_ingest.coverage_repair import _canonical

    runtime = Runtime(tmp_path)
    runtime.done.add(0)
    c = RepairCampaign(runtime)
    first = start(c)
    path = c._path(first["campaign_id"], 0)
    document = json.loads(path.read_text())
    document["payload"]["items"] = []
    document["checksum"] = sha256(_canonical(document["payload"])).hexdigest()
    path.write_bytes(_canonical(document))
    with pytest.raises(ValueError, match="evidence"):
        start(c)
    assert c._read()["status"] == "blocked"


@pytest.fixture
def era5_monthly_runtime(tmp_path):
    runtime = Runtime(tmp_path)
    runtime.pipeline_id = "era5_land"
    runtime.config = load_weather_config("config/pipelines/weather/era5_land.yaml")
    boundaries = [datetime(2020, month, 1, tzinfo=UTC) for month in range(1, 6)]
    runtime.inventory.available_objects = lambda _: [
        SimpleNamespace(
            selection_json=json.dumps(
                {"stream_id": "hourly_reanalysis", "window_start": start.isoformat(),
                 "window_end": end.isoformat()}
            )
        )
        for start, end in pairwise(boundaries)
    ]

    def report(*, start, end, grid, eligible_windows, limit):
        assert len(eligible_windows) == 1 and limit == 1
        runtime.audit_calls.append(start.month)
        item = CoverageRepairItem(
            "era5_land", "hourly_reanalysis", str(start.month), str(start.month),
            start, end, grid.cell_selection_digest, (),
            "skip_complete" if start.month in runtime.done else "fetch_provider",
        )
        return repair_plan_document([item], grid, source_id="era5_land")

    runtime.coverage_repair_report = report
    return runtime, boundaries


@pytest.mark.parametrize("legacy", [False, True])
def test_era5_continuation_reuses_verified_month_prefix_and_finally_reconciles(
    era5_monthly_runtime, legacy
):
    from hashlib import sha256

    from flashflood_data.pipelines.weather_ingest.coverage_repair import _canonical

    runtime, boundaries = era5_monthly_runtime
    runtime.done.add(1)
    c = RepairCampaign(runtime)
    first = c.start_repair_campaign(start=boundaries[0], end=boundaries[-1], limit=1)
    path = c._path(first["campaign_id"], 0)
    if legacy:
        state = c._read()
        state.pop("era5_audit_cursor", None)
        c._save(state)
        document = json.loads(path.read_text())
        document["payload"].pop("era5_audit_cursor", None)
        document["checksum"] = sha256(_canonical(document["payload"])).hexdigest()
        path.write_bytes(_canonical(document))
    original = path.read_bytes()
    current = plan(c, first)
    with pytest.raises(ValueError, match="progress"):
        c.continue_repair_campaign(current, run_id="parent")
    runtime.done.add(2)
    runtime.audit_calls.clear()
    child = c.continue_repair_campaign(current, run_id="parent")
    assert runtime.audit_calls == [2, 3]
    assert path.read_bytes() == original
    assert c.continue_repair_campaign(current, run_id="parent") == child
    assert runtime.audit_calls == [2, 3]

    runtime.done.update({3, 4})
    runtime.done.remove(1)
    runtime.audit_calls.clear()
    reopened = c.continue_repair_campaign(
        plan(c, {**first, "conf": child["conf"]}), run_id="child"
    )
    assert runtime.audit_calls == [3, 4, 1]
    assert reopened["trigger"]
    assert c._read()["era5_audit_cursor"] == 0
    runtime.done.add(1)
    assert c.continue_repair_campaign(
        plan(c, {**first, "conf": reopened["conf"]}), run_id="reopened"
    )["status"] == "completed"


def test_era5_retry_reuses_successor_plan_after_control_save_is_interrupted(
    era5_monthly_runtime, monkeypatch
):
    runtime, boundaries = era5_monthly_runtime
    runtime.done.add(1)
    c = RepairCampaign(runtime)
    first = c.start_repair_campaign(start=boundaries[0], end=boundaries[-1], limit=1)
    current = plan(c, first)
    runtime.done.add(2)

    def interrupted(state):
        raise KeyboardInterrupt("simulated process death")

    monkeypatch.setattr(c, "_save", interrupted)
    with pytest.raises(KeyboardInterrupt):
        c.continue_repair_campaign(current, run_id="parent")
    saved = c._path(first["campaign_id"], 1).read_bytes()
    runtime.audit_calls.clear()
    resumed = RepairCampaign(runtime)
    assert resumed.continue_repair_campaign(current, run_id="parent")["trigger"]
    assert runtime.audit_calls == []
    assert resumed._read()["era5_audit_cursor"] == 2
    assert resumed._path(first["campaign_id"], 1).read_bytes() == saved
