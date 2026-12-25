"""Publish a reproducible replay timeline over already audited Gold releases."""

import json
from datetime import UTC, datetime

import pyarrow as pa
from pyiceberg.exceptions import CommitFailedException, NoSuchTableError
from pyiceberg.expressions import And, EqualTo, In, LessThanOrEqual

from flashflood_data.core.lakehouse import LakehouseSettings
from flashflood_data.core.paths import ProjectPaths
from flashflood_data.pipelines.gold_basin_flood_assessment.inputs import REPLAY_RAINFALL_SOURCES
from flashflood_data.pipelines.gold_basin_flood_assessment.models import (
    ASSESSMENT_SIGNALS,
    WEATHER,
    canonical,
    digest,
    has_complete_signals,
)
from flashflood_data.pipelines.gold_flood_replay.models import JOB, ReplayRequest, replay_slots
from flashflood_data.shared.gold_impact_tables import RELEASE
from flashflood_data.shared.gold_replay_tables import RUN, SLOT
from flashflood_data.shared.metadata.service import MetaRecorder
from flashflood_data.shared.replay_contract import REPLAY_RAINFALL_POLICY
from flashflood_data.shared.spark.audit import SparkAudit, SparkAuditRequest
from flashflood_data.shared.spark.models import PinnedSnapshot, PublishedSnapshot
from flashflood_data.storage.iceberg import load_polaris_catalog, require_snapshot
from flashflood_data.storage.iceberg_schemas import table_schema
from flashflood_data.storage.iceberg_tables import IcebergTableStore

_EVENT = ("silver", "observed_flood_event")
_RUNS = ("meta", "pipeline_runs")
_ASSESSMENT = "gold.basin_flood_assessment"
_SIGNATURE = "gold-flood-replay-pinned-v2"
_CONTEXT = ("scope_id", "basin_version", "graph_version", "road_version", "routing_policy_id",
            "routing_profile_version", "access_build_version")
_TIMES = ("timeline_start", "timeline_end", "warmup_start")
_EXECUTION_OPTIONS = {"fill_missing", "upgrade_assessment_windows"}


def check_rainfall_sources(refs, *, rainfall_available):
    rain = [hour["rainfall"] for hour in refs.get("hours", ()) if hour.get("rainfall") is not None]
    if rainfall_available and not rain:
        raise ValueError("Replay release has rainfall without interval provenance")
    for sample in (*rain, *refs.get("storm_warmup", ())):
        if (sample.get("source_id"), sample.get("source_product")) not in REPLAY_RAINFALL_SOURCES:
            raise ValueError("Replay rainfall must come from GSMaP Standard or ERA5-Land")


def _has_all_windows(release, target):
    refs = json.loads(release.get("assessment_window_refs") or "[]")
    windows = {row["window_hours"] for row in refs if datetime.fromisoformat(row["target_time"]) == target}
    return windows == {1, 3, 6}


class ReplayRuntime:
    def __init__(self, catalog):
        self.catalog = catalog
        self.tables = IcebergTableStore(catalog)
        self.audit = SparkAudit(MetaRecorder(self.tables))

    def _snapshot(self, identifier):
        table = self.catalog.load_table(identifier)
        snapshot = table.current_snapshot()
        if snapshot is None:
            raise ValueError("Replay input table has no snapshot: " + ".".join(identifier))
        return table, snapshot.snapshot_id

    def _assessment_context(self, release, target, references, *, require_complete=False):
        [snapshot] = [sid for name, sid in references if name == _ASSESSMENT]
        assessments = self.catalog.load_table(tuple(_ASSESSMENT.split("."))).scan(
            snapshot_id=snapshot,
            row_filter=And(
                In("assessment_set_id", release["assessment_set_ids"]),
                EqualTo("target_time", target),
            ),
            selected_fields=("configuration_id", "threshold_version", "run_mode", "basin_version",
                             "source_refs", "window_hours", *ASSESSMENT_SIGNALS),
        ).to_arrow().to_pylist()
        contexts = {
            (row["configuration_id"], row["threshold_version"], row["run_mode"], row["basin_version"])
            for row in assessments
        }
        if len(contexts) != 1:
            raise ValueError("Replay release requires one assessment configuration")
        configuration, threshold, run_mode, basin_version = contexts.pop()
        if run_mode != "retrospective" or basin_version != release["basin_version"]:
            raise ValueError("Replay release and pinned assessment disagree")
        if require_complete and not any(
            row["window_hours"] == 3 and has_complete_signals(row) for row in assessments
        ):
            raise ValueError("Replay release lacks complete CURRENT 3-hour inputs")
        cn_versions = set()
        for row in assessments:
            refs = json.loads(row["source_refs"])
            check_rainfall_sources(refs, rainfall_available=row["rainfall_mm"] is not None)
            cn_versions.add(refs.get("curve_number", {}).get("cn_build_version"))
        cn_versions.discard(None)
        return configuration, threshold, next(iter(cn_versions)) if len(cn_versions) == 1 else None

    def _require_retained(self, references):
        for name, snapshot in references:
            require_snapshot(self.catalog.load_table(tuple(name.split("."))), snapshot, name)

    def _audited(self, ids, job):
        return {
            row["pipeline_run_id"]: row
            for row in self.catalog.load_table(_RUNS).scan(row_filter=And(
                In("pipeline_run_id", ids), EqualTo("job_name", job),
                In("status", ("succeeded", "succeeded_with_warning")),
            ), selected_fields=("pipeline_run_id", "quality_result_json", "metrics_json")
            ).to_arrow().to_pylist()
        }

    def compatible_releases(self, request, *, seed, cutoff):
        """Prefer explicit seeds, then the newest compatible published release by hour."""
        manifest, snapshot = self._snapshot(RELEASE)
        candidates = manifest.scan(snapshot_id=snapshot, row_filter=And(
            EqualTo("status", "PUBLISHED"), EqualTo("run_mode", "retrospective"),
            EqualTo("product_view", "CURRENT"), LessThanOrEqual("published_at", cutoff),
            *(EqualTo(field, seed["exposure_context"][field]) for field in _CONTEXT),
        )).to_arrow().to_pylist()
        existing_targets = seed["complete_window_targets"] if request.upgrade_assessment_windows else seed["targets"]
        remaining = set(request.targets) - set(existing_targets)
        candidates = [
            row for row in candidates if len(row["target_times"]) == 1
            and row["target_times"][0] in remaining
            and (not request.upgrade_assessment_windows or _has_all_windows(row, row["target_times"][0]))
        ]
        if not candidates:
            return {}
        audited = self._audited([row["release_id"] for row in candidates], "gold_impact_and_publish")
        selected = {}
        checked = set()
        for row in sorted(candidates, key=lambda entry: (
            entry["generation"], entry["published_at"], entry["release_id"],
        ), reverse=True):
            target = row["target_times"][0]
            audit = audited.get(row["release_id"])
            if target in selected or not audit or _policy(audit) != seed["impact_policy_id"]:
                continue
            refs = _references(row)
            try:
                self._require_retained(refs - checked)
                checked.update(refs)
                if self._assessment_context(row, target, refs, require_complete=True) != seed["assessment_context"]:
                    continue
            except (NoSuchTableError, ValueError):
                continue
            selected[target] = row["release_id"]
        return selected

    def plan(self, request: ReplayRequest, *, assessed_gaps=(), weather_snapshot_id=None,
             require_all_windows=False) -> dict:
        manifest, manifest_snapshot = self._snapshot(RELEASE)
        releases = manifest.scan(snapshot_id=manifest_snapshot, row_filter=And(
            EqualTo("status", "PUBLISHED"), In("release_id", request.release_ids),
        )).to_arrow().to_pylist()
        if len(releases) != len(request.release_ids) or {
            row["release_id"] for row in releases
        } != set(request.release_ids):
            raise ValueError("Replay requires one published manifest for each specified release")
        context = {tuple(row[field] for field in _CONTEXT) for row in releases}
        if len(context) != 1:
            raise ValueError("Replay releases must share scope, graph and routing versions")
        audited = self._audited(request.release_ids, "gold_impact_and_publish")
        if audited.keys() != set(request.release_ids):
            raise ValueError("Replay requires an audited Impact run for every release")
        [impact_policy] = {_policy(row) for row in audited.values()}

        by_target = {}
        pins = set()
        configs = set()
        for row in releases:
            if row["run_mode"] != request.replay_kind or row["product_view"] != "CURRENT":
                raise ValueError("Replay requires retrospective CURRENT releases")
            [target] = row["target_times"]
            if target in by_target:
                raise ValueError("Replay accepts one release per target")
            if require_all_windows and not _has_all_windows(row, target):
                raise ValueError(f"Replay release for {target.isoformat()} lacks audited 1/3/6-hour windows")
            references = _references(row)
            self._require_retained(references - pins)
            pins.update(references)
            configs.add(self._assessment_context(row, target, references))
            by_target[target] = {**row, "coverage_summary": json.loads(row["coverage_summary"])}
        if len(configs) != 1:
            raise ValueError("Replay releases must share assessment configuration and thresholds")
        configuration, threshold_version, _ = configs.pop()
        first = releases[0]

        # Prefer the original event snapshot when the published graph pinned it.
        event_refs = {sid for name, sid in pins if name == ".".join(_EVENT)}
        if len(event_refs) != 1:
            raise ValueError("Replay releases must pin one common Silver event snapshot")
        [event_snapshot] = event_refs
        [event] = self.catalog.load_table(_EVENT).scan(
            snapshot_id=event_snapshot, row_filter=And(
                EqualTo("flood_event_id", request.flood_event_id),
                EqualTo("event_revision", request.event_revision),
            ), selected_fields=("review_status", "quality_status", "event_type", "start_time", "end_time"),
        ).to_arrow().to_pylist()
        if event["review_status"] != "accepted" or event["quality_status"] not in {"passed", "warning"}:
            raise ValueError("Replay event revision must have accepted Silver evidence")
        if (
            event["end_time"] is not None and event["end_time"] < request.timeline_start
            or event["start_time"] is not None and event["start_time"] >= request.timeline_end
        ):
            raise ValueError("Replay timeline does not overlap the observed event")
        slots = replay_slots(request, by_target, assessed_gaps=assessed_gaps)
        if assessed_gaps and weather_snapshot_id:
            weather = (WEATHER, weather_snapshot_id)
            self._require_retained((weather,))
            pins.add(weather)
        stable_refs = [
            {"table_name": name, "iceberg_snapshot_id": snapshot} for name, snapshot in sorted(pins)
        ]
        identity = [_SIGNATURE, request.model_dump(mode="json", exclude=_EXECUTION_OPTIONS), stable_refs]
        if assessed_gaps:
            identity.append(sorted(stamp.isoformat() for stamp in assessed_gaps))
        replay_id = "replay-" + digest(identity)
        inputs = [*stable_refs, {
            "table_name": ".".join(RELEASE), "iceberg_snapshot_id": manifest_snapshot,
        }]
        return {
            "run": {
                **request.model_dump(mode="json", exclude={"release_ids", *_EXECUTION_OPTIONS}),
                "replay_run_id": replay_id, "pipeline_run_id": replay_id,
                "spatial_scope_id": first["scope_id"], "configuration_id": configuration,
                "input_snapshot_refs": canonical(inputs),
                "exposure_context": canonical({
                    **{field: first[field] for field in _CONTEXT},
                    "event_type": event["event_type"], "threshold_version": threshold_version,
                    "rainfall_source_policy": REPLAY_RAINFALL_POLICY,
                    "exposure_basis": "infrastructure_and_population_pinned_by_release",
                }),
                "impact_policy_id": impact_policy, "routing_policy_id": first["routing_policy_id"],
            },
            "slots": [{
                **slot, "slot_time": slot["slot_time"].isoformat(),
                **{field: canonical(slot[field]) for field in (
                    "assessment_set_refs", "release_refs", "coverage_summary",
                )},
                "replay_run_id": replay_id,
            } for slot in slots],
        }

    def seed(self, request, plan):
        releases = {
            row["release_id"]: row for row in self.catalog.load_table(RELEASE).scan(
                row_filter=In("release_id", request.release_ids),
            ).to_arrow().to_pylist()
        }
        release = releases[request.release_ids[0]]
        [target] = release["target_times"]
        [set_id] = release["assessment_set_ids"]
        audit = self._audited([set_id], "gold_basin_flood_assessment")[set_id]
        metadata = json.loads(audit["metrics_json"])["build_metadata"]
        return {
            "targets": [datetime.fromisoformat(slot["slot_time"]) for slot in plan["slots"]
                        if json.loads(slot["release_refs"])],
            "complete_window_targets": [
                stamp for row in releases.values() for stamp in row["target_times"]
                if _has_all_windows(row, stamp)
            ] if request.upgrade_assessment_windows else [],
            "assessment_context": self._assessment_context(release, target, _references(release)),
            "exposure_context": json.loads(plan["run"]["exposure_context"]),
            "impact_policy_id": plan["run"]["impact_policy_id"],
            "reference_set_id": metadata.get("reference_set_id"),
            "threshold_ref": metadata.get("classification_threshold_ref"),
        }

    def _append_once(self, identifier, rows, *, ignore=()):
        table = self.tables.ensure_table(identifier)
        payload = pa.Table.from_pylist(rows, schema=table_schema(identifier))
        expected = payload.to_pylist()
        replay_id = expected[0]["replay_run_id"]
        for _ in range(3):
            table.refresh()
            old = table.scan(row_filter=EqualTo("replay_run_id", replay_id)).to_arrow().to_pylist()
            if old:
                def comparable(items):
                    return sorted(
                        [{key: value for key, value in item.items() if key not in ignore}
                         for item in items],
                        key=lambda item: item.get("slot_index", 0),
                    )

                if comparable(old) != comparable(expected):
                    raise ValueError("Replay ID already names another immutable timeline")
                return table.current_snapshot().snapshot_id
            try:
                table.append(payload)
                return table.current_snapshot().snapshot_id
            except CommitFailedException:
                continue
        raise CommitFailedException("Replay could not commit after three attempts")

    def materialize_slots(self, plan) -> int:
        return self._append_once(SLOT, [{
            **row, "slot_time": datetime.fromisoformat(row["slot_time"]),
        } for row in plan["slots"]])

    def publish(self, plan, slot_snapshot_id: int, orchestrator_run_id: str) -> dict:
        run = dict(plan["run"])
        replay_id = run["replay_run_id"]
        table = self.tables.ensure_table(RUN)
        existing = table.scan(row_filter=EqualTo("replay_run_id", replay_id)).to_arrow().to_pylist()
        if existing:
            [published] = existing
            if published["status"] != "READY":
                raise ValueError("Unexpected persisted replay state")
            return {"replay_run_id": replay_id, "status": "READY", "reused": True}
        slots_table = self.catalog.load_table(SLOT)
        require_snapshot(slots_table, slot_snapshot_id, ".".join(SLOT))
        stored = slots_table.scan(snapshot_id=slot_snapshot_id, row_filter=EqualTo(
            "replay_run_id", replay_id,
        )).to_arrow().to_pylist()
        expected = [
            {**slot, "slot_time": datetime.fromisoformat(slot["slot_time"])} for slot in plan["slots"]
        ]
        if sorted(stored, key=lambda row: row["slot_index"]) != expected:
            raise ValueError("Replay slot snapshot differs from the prepared timeline")
        slots_name = ".".join(SLOT)
        now = datetime.now(UTC)
        missing = sum(row["data_status"] != "OK" for row in stored)
        audit = SparkAuditRequest(
            pipeline_run_id=replay_id, orchestrator_run_id=orchestrator_run_id, job_name=JOB,
            build_signature=replay_id, config_hash=digest([_SIGNATURE, run["configuration_id"]]),
            policy_id=_SIGNATURE, algorithm_version=_SIGNATURE, required_outputs=(slots_name,),
            input_snapshots=tuple(PinnedSnapshot(ref["table_name"], ref["iceberg_snapshot_id"])
                                  for ref in json.loads(run["input_snapshot_refs"])),
            started_at=now,
        )
        self.audit.finalize_success(
            audit, (PublishedSnapshot(slots_name, slot_snapshot_id, len(stored), 1),),
            quality_rows=({
                "pipeline_run_id": replay_id, "dataset_id": slots_name, "check_phase": "pre_publish",
                "rule_id": "full_release_coverage", "rule_version": "v1", "scope_key": replay_id,
                "severity": "warning", "status": "failed" if missing else "passed",
                "observed_value_json": canonical({"slots": len(stored), "missing": missing}),
                "expected_value_json": canonical({"missing": 0}), "failed_row_count": missing,
                "sample_uri": None, "snapshot_table": slots_name, "snapshot_id": slot_snapshot_id,
                "checked_at": now,
            },),
        )
        run.update({name: datetime.fromisoformat(run[name]) for name in _TIMES})
        self._append_once(RUN, [{
            **run, "slot_snapshot_id": slot_snapshot_id, "status": "READY", "published_at": now,
        }], ignore=("published_at",))
        return {"replay_run_id": replay_id, "status": "READY", "slot_count": len(stored),
                "missing_slot_count": missing}


def build_runtime() -> ReplayRuntime:
    root = ProjectPaths.discover().root
    settings = LakehouseSettings(_env_file=root / ".env", project_root=root)
    return ReplayRuntime(load_polaris_catalog(settings))


def _policy(row):
    return json.loads(row["quality_result_json"])["policy_id"]


def _references(release):
    return {
        (ref["table_name"], ref["iceberg_snapshot_id"])
        for field in ("input_snapshot_refs", "output_snapshot_refs")
        for ref in json.loads(release[field])
    }
