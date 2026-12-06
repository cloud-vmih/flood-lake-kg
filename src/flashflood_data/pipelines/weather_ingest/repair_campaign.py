"""Locked, durable orchestration of explicitly bounded coverage repair batches."""

import fcntl
import json
import logging
import os
import re
import tempfile
from contextlib import contextmanager
from copy import deepcopy
from datetime import datetime
from hashlib import sha256
from pathlib import Path
from time import perf_counter
from uuid import uuid4

from flashflood_data.pipelines.weather_ingest.coverage_repair import (
    _canonical,
    _utc,
    read_repair_plan,
    write_repair_plan,
)
from flashflood_data.pipelines.weather_ingest.repair_worklist import RepairWorklistStore, checksum

logger = logging.getLogger(__name__)


class RepairCampaignActive(ValueError):
    """An existing campaign owns this source pipeline."""

    def __init__(self, message, *, campaign=None):
        super().__init__(message)
        self.campaign = (
            {
                key: campaign.get(key)
                for key in ("campaign_id", "status", "sequence", "start", "end", "limit")
            }
            if campaign is not None
            else None
        )


class RepairCampaign:
    """Serialize audit/transition decisions on shared staging, never dataset writes."""

    def __init__(self, runtime):
        self.runtime = runtime
        token = sha256(self._dag_id().encode()).hexdigest()[:24]
        self.root = runtime.settings.staging_root / "weather" / "repair_campaigns" / token

    @contextmanager
    def _locked(self):
        self.root.mkdir(parents=True, exist_ok=True)
        with (self.root / "control.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            yield

    def _read(self):
        path = self.root / "control.json"
        return json.loads(path.read_bytes()) if path.exists() else None

    def _save(self, state):
        fd, name = tempfile.mkstemp(prefix=".control-", dir=self.root)
        try:
            with os.fdopen(fd, "wb") as stream:
                stream.write(_canonical(state))
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(name, self.root / "control.json")
            directory = os.open(self.root, os.O_DIRECTORY)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)
        finally:
            if os.path.exists(name):
                os.unlink(name)

    def _config_digest(self):
        return sha256(_canonical(self.runtime.config.model_dump(mode="json"))).hexdigest()

    def _validate(self, state, grid=None):
        if state["config_digest"] != self._config_digest():
            raise ValueError("repair campaign source configuration mismatch")
        grid = grid or self.runtime.read_source_grid()
        if state["grid"] != grid.to_document():
            raise ValueError("repair campaign grid requirement mismatch")
        return grid

    def _path(self, campaign_id, sequence):
        if not isinstance(campaign_id, str) or not re.fullmatch(r"[0-9a-f]{32}", campaign_id):
            raise ValueError("unsafe repair campaign ID")
        if type(sequence) is not int or sequence < 0:
            raise ValueError("invalid repair campaign batch sequence")
        return self.root / campaign_id / f"{sequence:06d}.json"

    def _maximum(self):
        return {"gsmap": 168, "era5_land": 1}.get(self.runtime.config.provider, 24)

    def _execution_limit(self, state):
        return state.get("next_object_limit", state["limit"])

    @staticmethod
    def _plan_limit(state, document):
        return document["payload"].get("object_limit", state["limit"])

    @staticmethod
    def _item_window(item):
        return (
            item["stream_id"],
            _utc(item["window_start"]).isoformat(),
            _utc(item["window_end"]).isoformat(),
        )

    def _spec(self, state, sequence):
        document = read_repair_plan(self._path(state["campaign_id"], sequence))
        return {
            "trigger_run_id": f"coverage_repair__{state['campaign_id']}__{sequence:06d}",
            "conf": {
                "mode": "coverage_repair",
                "campaign_id": state["campaign_id"],
                "batch_sequence": sequence,
                "object_limit": self._plan_limit(state, document),
                "auto_continue": True,
                "start": state["start"],
                "end": state["end"],
                "repair_plan_uri": str(self._path(state["campaign_id"], sequence)),
            },
        }

    def _dag_id(self):
        config_path = getattr(self.runtime, "config_path", None)
        if config_path is not None:
            from pathlib import Path

            names = {
                "gsmap_standard": "gsmap_standard_ingest",
                "gsmap_now": "gsmap_now_ingest",
                "era5_land": "era5_land_ingest",
                "ifs": "ifs_ingest",
            }
            name = Path(config_path).stem
            if name not in names:
                raise ValueError("repair campaign requires a known source DAG configuration")
            return names[name]
        provider = self.runtime.config.provider
        if provider == "gsmap":
            now = any(s.stream_id == "gauge_now" for s in self.runtime.config.streams)
            return "gsmap_now_ingest" if now else "gsmap_standard_ingest"
        return "era5_land_ingest" if provider == "era5_land" else "ifs_ingest"

    def _windows(self, start, end):
        streams = {stream.stream_id for stream in self.runtime.config.streams}
        windows = set()
        for row in (
            self.runtime.coverage_inventory_rows()
            if hasattr(self.runtime, "coverage_inventory_rows")
            else self.runtime.inventory.available_objects(self.runtime.config.source_id)
        ):
            try:
                selection = json.loads(row.selection_json)
                lower, upper = _utc(selection["window_start"]), _utc(selection["window_end"])
                stream = selection["stream_id"]
                if stream in streams and start <= lower < upper <= end:
                    windows.add((stream, lower.isoformat(), upper.isoformat()))
            except (ValueError, KeyError, TypeError):
                continue
        return [list(window) for window in sorted(windows)]

    def _advance_cursor(self, state, document, *, actions_proven=False):
        """Advance only the contiguous original prefix evidenced by this plan."""
        windows = state["windows"]
        payload = document["payload"]
        cursor = max(state.get("audit_cursor", 0), payload.get("audit_cursor", 0))
        if type(cursor) is not int or not 0 <= cursor <= len(windows):
            raise ValueError("invalid repair campaign audit cursor")
        represented = {}
        scope = {tuple(window) for window in windows}
        for item in payload["items"]:
            window = self._item_window(item)
            if window not in scope:
                raise ValueError("repair campaign audit expanded its immutable inventory scope")
            proven = item["action"] == "skip_complete" or actions_proven
            represented[window] = represented.get(window, True) and proven
        while cursor < len(windows) and represented.get(tuple(windows[cursor]), False):
            cursor += 1
        state["audit_cursor"] = cursor

    def _gsmap_audit(self, state, grid):
        """Audit bounded untouched windows, then reconcile the complete frozen scope."""
        windows = state["windows"]
        limit = self._execution_limit(state)
        cursor = state.get("audit_cursor", 0)
        if type(cursor) is not int or not 0 <= cursor <= len(windows):
            raise ValueError("invalid repair campaign audit cursor")
        while True:
            final = cursor == len(windows)
            chunk = windows if final else windows[cursor : cursor + limit]
            lower = min((window[1] for window in chunk), default=state["start"])
            upper = max((window[2] for window in chunk), default=state["end"])
            # The terminal audit must represent every original window before
            # selecting its bounded executable batch, including newly dirty ones.
            document = self.runtime.coverage_repair_report(
                start=_utc(state["start"] if final else lower),
                end=_utc(state["end"] if final else upper),
                limit=max(limit, len(windows)) if final else limit,
                grid=grid,
                eligible_windows=chunk,
                enrichment_limit=limit,
            )
            items = document["payload"]["items"]
            expected = {tuple(window) for window in chunk}
            represented = {self._item_window(item) for item in items}
            if represented - expected:
                raise ValueError("repair campaign audit expanded its immutable inventory scope")
            if expected - represented:
                raise ValueError("repair campaign audit missing immutable window evidence")
            actions = [item for item in items if item["action"] != "skip_complete"]
            if actions:
                if final:
                    indices = {tuple(window): index for index, window in enumerate(windows)}
                    cursor = min(indices[self._item_window(item)] for item in actions)
                    selected = {id(item) for item in actions[:limit]}
                    document["payload"]["items"] = [
                        item
                        for item in items
                        if item["action"] == "skip_complete" or id(item) in selected
                    ]
                break
            if final:
                break
            cursor += len(chunk)
        state["audit_cursor"] = cursor
        document["payload"]["audit_cursor"] = cursor
        return document

    def _era5_windows(self, state):
        return sorted(state["windows"], key=lambda row: (row[1], row[2], row[0]))

    def _era5_plan_cursor(self, payload, windows):
        # Legacy ERA5 plans kept only the first unfinished month. Its position
        # is a safe restart point after that plan passes the publication proof.
        represented = {self._item_window(item) for item in payload["items"]}
        if len(represented) != 1 or not represented.issubset(map(tuple, windows)):
            raise ValueError("ERA5 repair plan must represent one frozen window")
        window = represented.pop()
        has_actions = any(item["action"] != "skip_complete" for item in payload["items"])
        expected = windows.index(list(window)) if has_actions else len(windows)
        saved = payload.get("era5_audit_cursor", expected)
        if type(saved) is not int or saved != expected:
            raise ValueError("invalid ERA5 repair audit cursor in plan")
        return saved

    def _era5_audit(self, state, grid):
        """Audit one month at a time from the saved position."""
        windows = self._era5_windows(state)
        cursor = state.get("era5_audit_cursor", 0)
        if type(cursor) is not int or not 0 <= cursor <= len(windows):
            raise ValueError("invalid ERA5 repair audit cursor")
        # A final sweep can reopen an earlier month if its files or publication
        # evidence changed while this campaign was repairing later months.
        forward = list(range(cursor, len(windows)))
        indices = forward + (list(range(len(windows))) if cursor else [])
        started = perf_counter()
        for audited, index in enumerate(indices, start=1):
            window = windows[index]
            document = self.runtime.coverage_repair_report(
                start=_utc(window[1]),
                end=_utc(window[2]),
                limit=self._execution_limit(state),
                grid=grid,
                eligible_windows=[window],
            )
            items = document["payload"]["items"]
            if {self._item_window(item) for item in items} != {tuple(window)}:
                raise ValueError("ERA5 repair audit missing or unexpected frozen window evidence")
            if any(item["action"] != "skip_complete" for item in items):
                next_cursor = index
                break
        else:
            next_cursor = len(windows)
        state["era5_audit_cursor"] = next_cursor
        document["payload"]["era5_audit_cursor"] = next_cursor
        logger.info(
            "era5_repair_cursor_audit campaign=%s start_cursor=%d next_cursor=%d "
            "audited_windows=%d final_reconciliation=%s duration_s=%.6f",
            state["campaign_id"],
            cursor,
            next_cursor,
            audited,
            audited > len(forward),
            perf_counter() - started,
        )
        return document

    def _audit(self, state, sequence, grid):
        if state.get("execution_mode") == "worklist_v1":
            document = self._worklist_plan(state, sequence, grid)
            return bool(document["payload"]["items"])
        path = self._path(state["campaign_id"], sequence)
        if path.exists():
            document = read_repair_plan(path)
            payload = document["payload"]
            has_actions = any(i["action"] != "skip_complete" for i in payload["items"])
            if self.runtime.config.provider == "gsmap":
                # Restore only the prefix pinned when this immutable plan was
                # written. Legacy action plans migrate after current proof.
                cursor = payload.get("audit_cursor", state.get("audit_cursor", 0))
                if type(cursor) is not int or not 0 <= cursor <= len(state["windows"]):
                    raise ValueError("invalid repair campaign audit cursor")
                state["audit_cursor"] = cursor
                if not has_actions:
                    expected = {tuple(window) for window in state["windows"]}
                    represented = {self._item_window(item) for item in payload["items"]}
                    if expected != represented:
                        raise ValueError("repair campaign audit missing immutable window evidence")
                    state["audit_cursor"] = len(state["windows"])
            elif self.runtime.config.provider == "era5_land" and "era5_audit_cursor" in payload:
                state["era5_audit_cursor"] = self._era5_plan_cursor(
                    payload, self._era5_windows(state)
                )
            return has_actions
        if self.runtime.config.provider == "gsmap":
            document = self._gsmap_audit(state, grid)
        elif self.runtime.config.provider == "era5_land" and state["windows"]:
            document = self._era5_audit(state, grid)
        else:
            document = self.runtime.coverage_repair_report(
                start=_utc(state["start"]),
                end=_utc(state["end"]),
                limit=self._execution_limit(state),
                grid=grid,
                eligible_windows=state["windows"],
            )
        payload = document["payload"]
        scope = {tuple(window) for window in state["windows"]}
        for item in payload["items"]:
            if self._item_window(item) not in scope:
                raise ValueError("repair campaign audit expanded its immutable inventory scope")
        payload["object_limit"] = self._execution_limit(state)
        if "summary" in payload:
            payload["summary"].update(
                logical_windows=len(payload["items"]),
                complete_windows=sum(i["action"] == "skip_complete" for i in payload["items"]),
                planned_actions=sum(i["action"] != "skip_complete" for i in payload["items"]),
            )
        # Include identity inside the signed envelope, keeping old artifacts immutable.
        payload.update(campaign_id=state["campaign_id"], batch_sequence=sequence)
        if any(i["action"] == "unrecoverable" for i in payload["items"]):
            raise ValueError("repair campaign contains unrecoverable spatial gaps")
        document["checksum"] = sha256(_canonical(payload)).hexdigest()
        path.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(prefix=".plan-", dir=path.parent) as directory:
            staged = type(path)(directory) / "plan.json"
            write_repair_plan(document, staged)
            with staged.open("rb") as stream:
                os.fsync(stream.fileno())
            try:
                os.link(staged, path)
            except FileExistsError:
                if path.read_bytes() != staged.read_bytes():
                    raise ValueError("immutable repair campaign plan already exists") from None
            parent = os.open(path.parent, os.O_DIRECTORY)
            try:
                os.fsync(parent)
            finally:
                os.close(parent)
        return any(i["action"] != "skip_complete" for i in payload["items"])

    def _initialize_worklist(self, state, grid):
        if state.get("inventory_frozen"):
            return
        with self.runtime.repair_discovery_session(
            snapshot_refs=state.get("inventory_snapshots")
        ) as snapshots:
            state["inventory_snapshots"] = dict(snapshots)
            self._save(state)
            state["windows"] = self._windows(_utc(state["start"]), _utc(state["end"]))
            state["inventory_frozen"] = True
            self._save(state)
            self._prepare_worklist(state, 0, grid, snapshot_refs=snapshots)

    def _worklist_store(self, state):
        return RepairWorklistStore(self._path(state["campaign_id"], 0).parent / "worklist-v1")

    def _worklist_identity(self, state, generation):
        return {
            "schema_version": 1,
            "campaign_id": state["campaign_id"],
            "generation": generation,
            "source_id": self.runtime.config.source_id,
            "stream_ids": [stream.stream_id for stream in self.runtime.config.streams],
            "bounds": {"start": state["start"], "end": state["end"]},
            "config_digest": state["config_digest"],
            "grid_digest": checksum(state["grid"]),
            "inventory_digest": checksum({"windows": state["windows"]}),
        }

    def _validate_worklist_manifest(self, state, manifest, generation):
        expected = self._worklist_identity(state, generation)
        if any(manifest.get(key) != value for key, value in expected.items()):
            raise ValueError("repair worklist campaign/config/grid/inventory identity mismatch")

    @staticmethod
    def _logical_identity(item):
        identity = {
            key: item.get(key, "")
            for key in (
                "source_id",
                "source_version",
                "product",
                "stream_id",
                "window_start",
                "window_end",
            )
        }
        identity["variables"] = item.get("variables", [])
        identity["options"] = {
            key: value for key, value in item.get("options", {}).items() if key != "aoi_bounds"
        }
        if (
            identity["source_id"] == "gsmap"
            and identity["options"].get("value_kind") == "preceding_hour_sum"
        ):
            identity["options"]["value_kind"] = "rate"
        identity["source_cycle_id"] = item.get("source_cycle_id", item["window_start"])
        return identity

    def _prepare_worklist(self, state, generation, grid, *, snapshot_refs=None):
        """Audit bounded chunks against one pinned set of per-table snapshots."""
        started = perf_counter()
        store = self._worklist_store(state)
        uri = store.manifest_uri(generation)
        if store._path(uri).exists():
            document = store.read_artifact(uri)
            self._validate_worklist_manifest(state, document["payload"], generation)
            return uri, document
        identity = self._worklist_identity(state, generation)
        build = store.read_build_state(generation)
        if build:
            if build["identity"] != identity:
                raise ValueError("repair worklist preparation identity mismatch")
            snapshot_refs = build["input_snapshots"]
        elif generation == 0 and snapshot_refs is None:
            snapshot_refs = state.get("inventory_snapshots")
        with self.runtime.repair_discovery_session(snapshot_refs=snapshot_refs) as snapshots:
            snapshots = dict(snapshots)
            if snapshot_refs is not None and snapshots != snapshot_refs:
                raise ValueError("repair worklist preparation snapshot changed")
            if build is None:
                build = {
                    "identity": identity,
                    "input_snapshots": snapshots,
                    "next_segment": 0,
                    "segments": [],
                    "total_windows": 0,
                    "complete_windows": 0,
                    "pending_items": 0,
                }
                store.write_build_state(generation, build)
            windows = state["windows"]
            for index in range(build["next_segment"], (len(windows) + 499) // 500):
                chunk_started = perf_counter()
                chunk = windows[index * 500 : (index + 1) * 500]
                report = self.runtime.coverage_repair_report(
                    start=_utc(min(window[1] for window in chunk)),
                    end=_utc(max(window[2] for window in chunk)),
                    # Count actions, not windows: a window may contain several products/variables.
                    limit=2**31 - 1,
                    grid=grid,
                    eligible_windows=chunk,
                    enrichment_limit=0,
                    metadata_only=True,
                )["payload"]
                if report.get("input_snapshots") != snapshots:
                    raise ValueError("repair worklist evidence snapshot changed")
                expected = {tuple(window) for window in chunk}
                grouped = {}
                for item in report["items"]:
                    window = self._item_window(item)
                    if window not in expected:
                        raise ValueError("repair worklist audit expanded immutable inventory scope")
                    grouped.setdefault(window, []).append(item)
                if expected != set(grouped):
                    raise ValueError("repair worklist missing immutable window evidence")
                pending = []
                for item in report["items"]:
                    if item["action"] == "unrecoverable":
                        raise ValueError("repair worklist contains unrecoverable spatial gaps")
                    if item["action"] == "skip_complete":
                        continue
                    logical = self._logical_identity(item)
                    reasons = list(item.get("reason_codes", ()))
                    if item.get("missing_indices"):
                        reasons.append("missing_cells")
                    if item.get("publication_complete") is False:
                        reasons.append("missing_publication")
                    if not item.get("data_complete"):
                        reasons.append("missing_slices")
                    candidates = item.get("candidate_object_ids") or [item["object_id"]]
                    pending.append(
                        {
                            "work_id": checksum(
                                {
                                    "campaign_id": state["campaign_id"],
                                    "generation": generation,
                                    "logical_identity": logical,
                                    "required_digest": item["requirement_digest"],
                                }
                            ),
                            "logical_identity": logical,
                            "candidate_object_ids": sorted(set(candidates)),
                            "required_digest": item["requirement_digest"],
                            "reason_codes": sorted(set(reasons)),
                            "action_hint": item.get("action_hint", "resolve_in_batch"),
                            "evidence_refs": {"input_snapshots": snapshots},
                            "action_entry": item,
                        }
                    )
                complete = sum(
                    all(item["action"] == "skip_complete" for item in items)
                    for items in grouped.values()
                )
                segment = {
                    "schema_version": 1,
                    "campaign_id": state["campaign_id"],
                    "generation": generation,
                    "index": index,
                    "windows": chunk,
                    "total_windows": len(chunk),
                    "complete_windows": complete,
                    "items": pending,
                    "input_snapshots": snapshots,
                }
                segment_uri = store.write_segment(generation, index, segment)
                ref = {
                    "uri": Path(segment_uri).relative_to(store.root).as_posix(),
                    "checksum": checksum(segment),
                    "total_windows": len(chunk),
                    "complete_windows": complete,
                    "pending_items": len(pending),
                }
                build["segments"].append(ref)
                for key in ("total_windows", "complete_windows", "pending_items"):
                    build[key] += ref[key]
                build["next_segment"] = index + 1
                store.write_build_state(generation, build)
                logger.info(
                    "repair_worklist_prepare_chunk campaign=%s generation=%d chunk=%d windows=%d pending=%d duration_s=%.6f",
                    state["campaign_id"],
                    generation,
                    index,
                    len(chunk),
                    len(pending),
                    perf_counter() - chunk_started,
                )
        if (
            build["total_windows"] != len(state["windows"])
            or build["next_segment"] != (len(state["windows"]) + 499) // 500
            or len(build["segments"]) != build["next_segment"]
        ):
            raise ValueError("repair worklist checkpoint does not cover the original scope")
        manifest = dict(
            **identity,
            input_snapshots=build["input_snapshots"],
            **{
                key: build[key]
                for key in ("segments", "total_windows", "complete_windows", "pending_items")
            },
        )
        uri = store.finalize(generation, manifest)
        logger.info(
            "repair_worklist_prepare campaign=%s generation=%d windows=%d pending=%d duration_s=%.6f",
            state["campaign_id"],
            generation,
            len(state["windows"]),
            build["pending_items"],
            perf_counter() - started,
        )
        return uri, store.read_artifact(uri)

    def _activate_worklist(self, state, generation, uri, document, *, offset=0):
        self._validate_worklist_manifest(state, document["payload"], generation)
        if type(offset) is not int or not 0 <= offset <= document["payload"]["pending_items"]:
            raise ValueError("invalid repair worklist offset")
        state.update(
            execution_mode="worklist_v1",
            generation=generation,
            worklist_manifest_uri=uri,
            worklist_checksum=document["checksum"],
            next_item_offset=offset,
            pending_items=document["payload"]["pending_items"],
        )

    def _publish_worklist_plan(self, state, sequence, document):
        path = self._path(state["campaign_id"], sequence)
        document["checksum"] = checksum(document["payload"])
        path.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(prefix=".plan-", dir=path.parent) as directory:
            staged = Path(directory) / "plan.json"
            write_repair_plan(document, staged)
            with staged.open("rb") as stream:
                os.fsync(stream.fileno())
            try:
                os.link(staged, path)
            except FileExistsError:
                if path.read_bytes() != staged.read_bytes():
                    raise ValueError("immutable repair campaign plan already exists") from None
            parent = os.open(path.parent, os.O_DIRECTORY)
            try:
                os.fsync(parent)
            finally:
                os.close(parent)

    def _worklist_plan(self, state, sequence, grid):
        self._initialize_worklist(state, grid)
        path = self._path(state["campaign_id"], sequence)
        store = self._worklist_store(state)
        if path.exists():
            document = read_repair_plan(path)
            marker = document["payload"].get("worklist_v1")
            if not marker:
                raise ValueError("repair worklist cannot replace a prepared legacy batch")
            manifest = store.read_artifact(marker["manifest_uri"])
            if manifest["checksum"] != marker["manifest_checksum"]:
                raise ValueError("repair worklist manifest checksum mismatch")
            self._activate_worklist(
                state,
                marker["generation"],
                marker["manifest_uri"],
                manifest,
                offset=marker["offset"],
            )
            return document
        generation = state.get("generation", 0)
        uri, manifest = self._prepare_worklist(state, generation, grid)
        if (
            state.get("worklist_checksum")
            and state["generation"] == generation
            and state["worklist_checksum"] != manifest["checksum"]
        ):
            raise ValueError("repair worklist control checksum mismatch")
        self._activate_worklist(
            state, generation, uri, manifest, offset=state.get("next_item_offset", 0)
        )
        # Only an exhausted queue triggers another complete bounded reconciliation.
        if state["pending_items"] and state["next_item_offset"] == state["pending_items"]:
            generation += 1
            uri, manifest = self._prepare_worklist(state, generation, grid)
            self._activate_worklist(state, generation, uri, manifest)
        items = store.read_batch(uri, state["next_item_offset"], self._execution_limit(state))
        resolved = [item["action_entry"] for item in items]
        batch_snapshots = {}
        scope_migration = {}
        if items:
            windows = [list(self._item_window(item["action_entry"])) for item in items]
            candidates = sorted(
                {object_id for item in items for object_id in item["candidate_object_ids"]}
            )
            report = self.runtime.coverage_repair_report(
                start=_utc(min(window[1] for window in windows)),
                end=_utc(max(window[2] for window in windows)),
                limit=2**31 - 1,
                grid=grid,
                eligible_windows=windows,
                candidate_object_ids=candidates,
                eligible_logical_identities=[item["logical_identity"] for item in items],
                enrichment_limit=self._execution_limit(state),
                metadata_only=False,
            )["payload"]
            by_identity = {checksum(self._logical_identity(item)): item for item in report["items"]}
            resolved = []
            for item in items:
                current = by_identity.get(checksum(item["logical_identity"]))
                if current is None:
                    raise ValueError("repair worklist batch missing logical identity evidence")
                # Keep an action in the signed plan so the runtime proves a concurrent completion
                # again before confirming the receipt, including its actual published object ID.
                resolved.append(
                    item["action_entry"] if current["action"] == "skip_complete" else current
                )
            batch_snapshots = report.get("input_snapshots", {})
            scope_migration = report.get("scope_migration", {})
        payload = {
            "version": "weather-coverage-repair-v1",
            "source_id": self.runtime.config.source_id,
            "grid": grid.to_document(),
            "input_snapshots": manifest["payload"]["input_snapshots"],
            "items": resolved,
            "batch_input_snapshots": batch_snapshots,
            "scope_migration": scope_migration,
            "campaign_id": state["campaign_id"],
            "batch_sequence": sequence,
            "object_limit": self._execution_limit(state),
            "execution_mode": "worklist_v1",
            "eligible_windows": [list(self._item_window(item["action_entry"])) for item in items],
            "candidate_object_ids": sorted(
                {object_id for item in items for object_id in item["candidate_object_ids"]}
            ),
            "output_object_ids": [],
            "worklist_v1": {
                "manifest_uri": uri,
                "manifest_checksum": manifest["checksum"],
                "generation": generation,
                "offset": state["next_item_offset"],
                "work_ids": [item["work_id"] for item in items],
            },
        }
        document = {"payload": payload}
        self._publish_worklist_plan(state, sequence, document)
        return document

    def _read_valid_receipt(self, state, document):
        receipt = self._worklist_store(state).read_receipt(document["payload"]["batch_sequence"])
        if receipt is not None:
            payload = receipt["payload"]
            if (
                payload["campaign_id"] != state["campaign_id"]
                or payload["plan_checksum"] != document["checksum"]
            ):
                raise ValueError("repair worklist receipt plan identity mismatch")
        return receipt

    def _confirm_worklist_batch(self, state, document, proof):
        """Publish proof before moving the queue; immutable receipts survive retries."""
        started = perf_counter()
        payload = document["payload"]
        marker = payload["worklist_v1"]
        store = self._worklist_store(state)
        manifest = store.read_artifact(marker["manifest_uri"])
        if manifest["checksum"] != marker["manifest_checksum"]:
            raise ValueError("repair worklist manifest checksum mismatch")
        self._activate_worklist(
            state, marker["generation"], marker["manifest_uri"], manifest, offset=marker["offset"]
        )
        receipt = self._read_valid_receipt(state, document)
        if receipt is None:
            ids = sorted(set(proof.get("confirmed_object_ids", ())))
            if (
                proof.get("missing")
                or proof.get("repair_reparse_object_ids")
                or proof.get("unknown")
                or proof.get("blocked")
            ):
                raise ValueError("repair campaign made no progress: batch proof is incomplete")
            if marker["work_ids"] and not ids:
                raise ValueError("repair worklist proof contains no confirmed published object IDs")
            receipt_payload = {
                "schema_version": 1,
                "campaign_id": state["campaign_id"],
                "batch_sequence": payload["batch_sequence"],
                "plan_checksum": document["checksum"],
                "manifest_checksum": marker["manifest_checksum"],
                "generation": marker["generation"],
                "work_ids": marker["work_ids"],
                "object_ids": ids,
                "input_snapshots": proof.get("input_snapshots", {}),
                "parser_version": self.runtime.config.parser_version,
                "proof_digest": checksum(proof),
                "next_item_offset": marker["offset"] + len(marker["work_ids"]),
            }
            store.write_receipt(payload["batch_sequence"], receipt_payload)
            receipt = store.read_receipt(payload["batch_sequence"])
        proven = receipt["payload"]
        if (
            proven["manifest_checksum"] != marker["manifest_checksum"]
            or proven["work_ids"] != marker["work_ids"]
            or proven["next_item_offset"] != marker["offset"] + len(marker["work_ids"])
        ):
            raise ValueError("repair worklist receipt scope mismatch")
        state["next_item_offset"] = proven["next_item_offset"]
        logger.info(
            "repair_worklist_receipt campaign=%s batch=%d items=%d objects=%d duration_s=%.6f",
            state["campaign_id"],
            payload["batch_sequence"],
            len(marker["work_ids"]),
            len(proven["object_ids"]),
            perf_counter() - started,
        )
        return proven

    def _migrate_worklist(self, state, document, proof, grid):
        """Cross the legacy boundary only after the unchanged batch has current proof."""
        store = self._worklist_store(state)
        payload = document["payload"]
        receipt = self._read_valid_receipt(state, document)
        if receipt is None:
            if (
                proof.get("unknown")
                or proof.get("blocked")
                or not proof.get("confirmed_object_ids")
                or not proof.get("input_snapshots")
            ):
                raise ValueError(
                    "repair migration proof requires confirmed published object IDs and snapshots"
                )
            store.write_receipt(
                payload["batch_sequence"],
                {
                    "schema_version": 1,
                    "campaign_id": state["campaign_id"],
                    "batch_sequence": payload["batch_sequence"],
                    "plan_checksum": document["checksum"],
                    "object_ids": sorted(set(proof.get("confirmed_object_ids", ()))),
                    "input_snapshots": proof.get("input_snapshots", {}),
                    "parser_version": self.runtime.config.parser_version,
                    "proof_digest": checksum(proof),
                },
            )
        uri, manifest = self._prepare_worklist(state, 0, grid)
        store.write_migration(
            {
                "schema_version": 1,
                "campaign_id": state["campaign_id"],
                "old_sequence": payload["batch_sequence"],
                "original_limit": state["limit"],
                "old_batch_limit": self._plan_limit(state, document),
                "old_plan_checksum": document["checksum"],
                "manifest_checksum": manifest["checksum"],
                "worklist_manifest_uri": uri,
                "next_sequence": payload["batch_sequence"] + 1,
                "config_digest": state["config_digest"],
                "grid_digest": checksum(state["grid"]),
                "inventory_digest": checksum({"windows": state["windows"]}),
            }
        )
        self._activate_worklist(state, 0, uri, manifest)
        state["inventory_frozen"] = True
        state.pop("migration_pending", None)

    def request_worklist_migration(self, *, campaign_id=None):
        if self.runtime.config.provider != "gsmap":
            raise ValueError("worklist repair strategy supports GSMaP only")
        with self._locked():
            state = self._read()
            if not state or state["status"] == "completed":
                raise ValueError("no active repair campaign to migrate")
            if campaign_id is not None and state["campaign_id"] != campaign_id:
                raise ValueError("repair campaign migration identity mismatch")
            self._validate(state)
            if state.get("execution_mode") == "worklist_v1":
                return {
                    "campaign_id": state["campaign_id"],
                    "migration_pending": False,
                    "execution_mode": "worklist_v1",
                }
            state["migration_pending"] = True
            self._save(state)
            return {"campaign_id": state["campaign_id"], "migration_pending": True}

    def _block(self, state, error):
        state.update(status="blocked", error=str(error))
        self._save(state)

    def start_repair_campaign(
        self, *, start: datetime, end: datetime, limit: int, strategy=None
    ) -> dict:
        if strategy not in {None, "cursor", "worklist-v1"}:
            raise ValueError("unknown repair campaign strategy")
        if strategy == "worklist-v1" and self.runtime.config.provider != "gsmap":
            raise ValueError("worklist repair strategy supports GSMaP only")
        start, end = _utc(start), _utc(end)
        maximum = self._maximum()
        if end <= start or type(limit) is not int or not 1 <= limit <= maximum:
            raise ValueError(
                f"repair campaign requires increasing UTC bounds and limit 1..{maximum}"
            )
        request = {"start": start.isoformat(), "end": end.isoformat(), "limit": limit}
        with self._locked():
            state = self._read()
            if state and state["status"] != "completed":
                if any(state[key] != value for key, value in request.items()):
                    raise RepairCampaignActive(
                        "another repair campaign is active for this pipeline",
                        campaign=state,
                    )
                if strategy == "worklist-v1" and state.get("execution_mode") != "worklist_v1":
                    raise ValueError("legacy campaign requires explicit worklist migration")
                try:
                    self._validate(state)
                except Exception as error:
                    self._block(state, error)
                    raise
            else:
                grid = self.runtime.read_source_grid()
                state = dict(
                    **request,
                    campaign_id=uuid4().hex,
                    status="active",
                    sequence=0,
                    config_digest=self._config_digest(),
                    grid=grid.to_document(),
                    successors={},
                    windows=[],
                )
                if strategy == "worklist-v1":
                    state.update(
                        execution_mode="worklist_v1",
                        generation=0,
                        next_item_offset=0,
                        inventory_frozen=False,
                    )
                    self._save(state)
                    try:
                        self._initialize_worklist(state, grid)
                    except Exception as error:
                        self._block(state, error)
                        raise
                else:
                    state["windows"] = self._windows(start, end)
                    self._save(state)
            try:
                prepared = self._path(state["campaign_id"], state["sequence"]).exists()
                has_actions = self._audit(state, state["sequence"], self._validate(state))
                if not prepared or not has_actions:
                    state["status"] = "active" if has_actions else "completed"
                    state.pop("error", None)
                self._save(state)
            except Exception as error:
                self._block(state, error)
                raise
            spec = (
                self._spec(state, state["sequence"])
                if state["status"] != "completed"
                else {"trigger_run_id": None, "conf": None}
            )
            return dict(
                campaign_id=state["campaign_id"],
                status=state["status"],
                dag_id=self._dag_id(),
                **(
                    {
                        key: state[key]
                        for key in (
                            "execution_mode",
                            "generation",
                            "worklist_checksum",
                            "pending_items",
                            "next_item_offset",
                        )
                        if key in state
                    }
                ),
                **spec,
            )

    def repair_campaign_plan(
        self, *, campaign_id: str, batch_sequence: int, run_id: str, grid
    ) -> dict:
        path = self._path(campaign_id, batch_sequence)
        with self._locked():
            state = self._read()
            if not state or state["campaign_id"] != campaign_id:
                raise ValueError("unknown repair campaign")
            try:
                self._validate(state, grid)
                if batch_sequence > state["sequence"]:
                    raise ValueError("repair campaign batch has not been prepared")
                document = read_repair_plan(path)
                started = perf_counter()
                result = self.runtime._coverage_repair_plan(
                    repair_plan_uri=str(path),
                    requested_limit=str(self._plan_limit(state, document)),
                    grid=grid,
                    requested_start=state["start"],
                    requested_end=state["end"],
                )
                logger.info(
                    "repair_worklist_precheck campaign=%s batch=%d objects=%d missing=%d reparse=%d duration_s=%.6f",
                    campaign_id,
                    batch_sequence,
                    len(document["payload"]["items"]),
                    len(result.get("missing", ())),
                    len(result.get("repair_reparse_object_ids", ())),
                    perf_counter() - started,
                )
                result.update(campaign_id=campaign_id, batch_sequence=batch_sequence)
                return result
            except Exception as error:
                self._block(state, error)
                raise

    def continue_repair_campaign(self, plan: dict, *, run_id: str) -> dict:
        campaign_id, sequence = plan["campaign_id"], plan["batch_sequence"]
        path = self._path(campaign_id, sequence)
        with self._locked():
            state = self._read()
            if not state or state["campaign_id"] != campaign_id:
                raise ValueError("unknown repair campaign")
            previous_state = deepcopy(state)
            started = perf_counter()
            try:
                grid = self._validate(state)
                key = str(sequence)
                if key in state["successors"]:
                    return state["successors"][key]
                if sequence != state["sequence"]:
                    raise ValueError("repair campaign batch is not current")
                document = read_repair_plan(path)
                saved_receipt = (
                    self._read_valid_receipt(state, document)
                    if state.get("execution_mode") == "worklist_v1"
                    or state.get("migration_pending")
                    else None
                )
                proof_started = perf_counter()
                proof = (
                    {}
                    if saved_receipt is not None
                    else self.runtime._coverage_repair_plan(
                        repair_plan_uri=str(path),
                        requested_limit=str(self._plan_limit(state, document)),
                        grid=grid,
                        requested_start=state["start"],
                        requested_end=state["end"],
                    )
                )
                logger.info(
                    "repair_worklist_proof campaign=%s batch=%d confirmed=%d receipt_replay=%s duration_s=%.6f",
                    campaign_id,
                    sequence,
                    len(proof.get("confirmed_object_ids", ())),
                    saved_receipt is not None,
                    perf_counter() - proof_started,
                )
                if proof.get("missing") or proof.get("repair_reparse_object_ids"):
                    raise ValueError(
                        "repair campaign made no progress: processed windows remain incomplete"
                    )
                if state.get("execution_mode") == "worklist_v1":
                    self._confirm_worklist_batch(state, document, proof)
                elif self.runtime.config.provider == "gsmap":
                    actions = [
                        i for i in document["payload"]["items"] if i["action"] != "skip_complete"
                    ]
                    if len(actions) > self._plan_limit(state, document):
                        raise ValueError(
                            "repair campaign made no progress: batch proof is incomplete"
                        )
                    self._advance_cursor(state, document, actions_proven=True)
                elif self.runtime.config.provider == "era5_land" and state["windows"]:
                    # Recheck this month to account for additional logical groups
                    # that may have been omitted by the one-object batch limit.
                    state["era5_audit_cursor"] = self._era5_plan_cursor(
                        document["payload"], self._era5_windows(state)
                    )
                if state.get("migration_pending"):
                    self._migrate_worklist(state, document, proof, grid)
                next_sequence = sequence + 1
                has_actions = self._audit(state, next_sequence, grid)
                status = "active" if has_actions else "completed"
                result = (
                    dict(trigger=True, status=status, **self._spec(state, next_sequence))
                    if has_actions
                    else {"trigger": False, "status": status, "trigger_run_id": None, "conf": None}
                )
                state.update(sequence=next_sequence, status=status)
                state["successors"][key] = result
                state.pop("error", None)
                self._save(state)
                logger.info(
                    "repair_campaign_continuation campaign=%s batch=%d status=%s duration_s=%.6f",
                    campaign_id,
                    sequence,
                    status,
                    perf_counter() - started,
                )
                return result
            except Exception as error:
                self._block(previous_state, error)
                raise

    def configure_next_batch(self, *, limit: int, campaign_id: str | None = None) -> dict:
        """Tune only future immutable batches of the current campaign."""
        maximum = self._maximum()
        if type(limit) is not int or not 1 <= limit <= maximum:
            raise ValueError(f"repair campaign next batch limit must be within 1..{maximum}")
        with self._locked():
            state = self._read()
            if not state or state["status"] == "completed":
                raise ValueError("no active repair campaign to configure")
            if campaign_id is not None and state["campaign_id"] != campaign_id:
                raise ValueError("repair campaign configuration identity mismatch")
            self._validate(state)
            state["next_object_limit"] = limit
            self._save(state)
            return {"campaign_id": state["campaign_id"], "next_object_limit": limit}

    def assert_no_active_repair_campaign(self) -> None:
        with self._locked():
            state = self._read()
            if state and state["status"] != "completed":
                raise RepairCampaignActive(
                    "repair campaign owns this pipeline; resume its current batch"
                )
