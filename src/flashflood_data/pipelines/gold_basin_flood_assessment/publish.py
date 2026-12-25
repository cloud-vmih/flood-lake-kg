"""Assemble complete, immutable assessment sets and publish them with Meta evidence."""

import json
import logging
from collections import defaultdict
from dataclasses import dataclass
from datetime import UTC, datetime
from math import isfinite
from time import monotonic

import pyarrow as pa
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.expressions import And, EqualTo, In, IsNull, LessThanOrEqual

from flashflood_data.live.threshold_policy import PDIR_DECISION_POLICY
from flashflood_data.pipelines.gold_basin_flood_assessment.models import (
    ASSESSMENT_SIGNALS,
    HOUR,
    JOB,
    OUTPUT,
    REFERENCE,
    SIMULATION_POLICY,
    WINDOW_HOURS,
    AssessmentRequest,
    SimulationAssessmentRequest,
    assessment_scope_id,
    canonical,
    digest,
    has_complete_signals,
)
from flashflood_data.pipelines.gold_basin_flood_assessment.policy_a import apply_policy_a
from flashflood_data.pipelines.gold_basin_flood_assessment.seasonal import SeasonalReferences
from flashflood_data.shared.metadata.service import MetaRecorder
from flashflood_data.shared.spark.audit import SparkAudit, SparkAuditRequest, SparkAuditSuccess
from flashflood_data.shared.spark.models import PinnedSnapshot, PublishedSnapshot
from flashflood_data.storage.iceberg import require_snapshot
from flashflood_data.storage.iceberg_schemas import table_schema
from flashflood_data.storage.iceberg_tables import IcebergTableStore

_TABLE = tuple(OUTPUT.split("."))
_SUCCESS = ("succeeded", "succeeded_with_warning")
_HISTORY_CONTEXT = (
    "spatial_scope_id", "configuration_id", "run_mode", "assessment_type",
)
_LOG = logging.getLogger(__name__)


@dataclass(frozen=True)
class AssessmentSet:
    set_id: str
    target: datetime
    window_hours: int
    rows: tuple[dict, ...]


def _timestamp(value):
    value = datetime.fromisoformat(value) if isinstance(value, str) else value
    if value is not None and (value.tzinfo is None or value.utcoffset() is None):
        raise ValueError("Gold output time requires a timezone")
    return None if value is None else value.astimezone(UTC)


def _candidate(row, *, live_pdir=False, simulation=None):
    target = _timestamp(row["target_time"])
    cutoff = _timestamp(row.get("observation_cutoff"))
    if target is None or (cutoff is not None and cutoff > target):
        raise ValueError("Gold assessment time domain is invalid")
    for signal in ASSESSMENT_SIGNALS:
        value = row[signal]
        if value is not None and (not isfinite(value) or value < 0):
            raise ValueError(f"Gold assessment signal outside domain: {signal}")
    available = sum(row[signal] is not None for signal in ASSESSMENT_SIGNALS)
    status = "NO_DATA" if not available else "OK" if available == len(ASSESSMENT_SIGNALS) else "PARTIAL"
    evidence = row["source_refs"].get("classification", {})
    if simulation:
        if (row.get("simulation_id") != simulation.simulation_id
                or row.get("calibration_status") != "experimental"
                or evidence.get("reference_status") != "assumed"
                or any(evidence.get(key) != getattr(simulation, key)
                       for key in ("simulation_id", "sequence", "revision", "graph_version"))
                or any(row.get(key) is not None for key in (
                    "rain_reference_id", "excess_threshold_ref_id", "runoff_threshold_ref_id",
                    "moisture_reference_id", "threshold_version",
                ))):
            raise ValueError("Simulation candidate does not belong to the requested frame")
    elif (row.get("simulation_id") is not None or evidence.get("simulation_id") is not None
          or evidence.get("policy_id") == SIMULATION_POLICY):
        raise ValueError("Simulation candidate in regular assessment")
    if live_pdir or simulation:
        status = evidence["input_data_status"]
        policy = SIMULATION_POLICY if simulation else PDIR_DECISION_POLICY
        if evidence["policy_id"] != policy or status not in {"OK", "PARTIAL", "NO_DATA"}:
            raise ValueError("invalid Live classification evidence")
    if row["data_status"] != status or row["quality_status"] not in {"passed", "warning"}:
        raise ValueError("Gold assessment status does not match signal availability")
    for name in ("cn_base", "cn_selected"):
        value = row.get(name)
        if value is not None and (not isfinite(value) or not 0 < value <= 100):
            raise ValueError(f"Gold Curve Number outside domain: {name}")
    for name in ("rain_reference_mm", "rain_ratio"):
        value = row.get(name)
        if value is not None and (not isfinite(value) or value < 0):
            raise ValueError(f"Gold assessment rain reference outside domain: {name}")
    moisture = row.get("soil_moisture_at_event_start")
    if moisture is not None and (not isfinite(moisture) or not 0 <= moisture <= 1):
        raise ValueError("Gold assessment antecedent soil moisture outside domain")
    if not all(isinstance(row[name], dict) for name in ("source_refs", "coverage_by_signal")):
        raise ValueError("Gold assessment requires structured coverage and source references")
    return {
        **row,
        "target_time": target.isoformat(),
        "observation_cutoff": cutoff.isoformat() if cutoff is not None else None,
        "reason_codes": sorted(set(row["reason_codes"]) if live_pdir or simulation else {*row["reason_codes"], "THRESHOLD_UNCALIBRATED"}),
        "quality_status": "warning" if status != "OK" else row["quality_status"],
    }


def _plan_windows(plan) -> tuple[int, ...]:
    return tuple(plan.get("config", {}).get("window_hours", (WINDOW_HOURS,)))


def _rank_policy_results(rows):
    groups = defaultdict(list)
    for row in rows:
        if row.get("ranking_ratio") is None:
            continue
        evidence = row["source_refs"]["classification"]
        comparable = [
            [signal, ref["source_profile"], ref["threshold"]["quantile"]]
            for signal, ref in evidence["signals"].items()
            if row["excess_ratio" if signal == "excess_rainfall_mm" else "runoff_ratio"] is not None
        ]
        groups[canonical(comparable)].append(row)
    for group in groups.values():
        for rank, row in enumerate(
            sorted(group, key=lambda row: (-row["ranking_ratio"], row["basin_id"])), start=1,
        ):
            row["priority_rank"] = rank


def prepare_sets(plan, candidates, *, thresholds=None, seasonal=None) -> tuple[AssessmentSet, ...]:
    """Hash the whole selected basin set, independently from order and snapshot metadata."""
    live_pdir = "live_pdir" in plan
    simulation = None
    if "simulation" in plan:
        simulation = SimulationAssessmentRequest.model_validate(plan["request"])
        if (live_pdir or thresholds or seasonal or _plan_windows(plan) != (3,)
                or not plan["is_full_scope"] or len(set(plan["basin_ids"])) != 179
                or any(plan["simulation"].get(key) != getattr(simulation, key)
                       for key in ("simulation_id", "sequence", "revision", "graph_version"))):
            raise ValueError("Invalid simulation assessment context")
        request = simulation
    else:
        request = AssessmentRequest.model_validate(plan["request"])
    if request.run_mode == "operational" and thresholds is not None and thresholds.validation_status == "experimental":
        thresholds = None
    expected_basins = set(plan["basin_ids"])
    scope = assessment_scope_id(plan["basin_version"], expected_basins)
    expected_groups = {(target, window) for target in request.targets for window in _plan_windows(plan)}
    groups = defaultdict(dict)
    for row in candidates:
        selected = _candidate(row, live_pdir=live_pdir, simulation=simulation)
        target = _timestamp(selected["target_time"])
        window = selected.get("window_hours", WINDOW_HOURS)
        basin = selected["basin_id"]
        if type(window) is not int or (target, window) not in expected_groups:
            raise ValueError("Gold assessment candidate uses an unexpected target or window")
        if basin in groups[target, window]:
            raise ValueError(f"duplicate Gold assessment candidate for {basin} at {target} ({window}h)")
        if selected["basin_version"] != plan["basin_version"]:
            raise ValueError("Gold assessment candidate uses a different basin version")
        if seasonal is not None:
            selected = seasonal.apply_rain(selected, request)
        if not live_pdir and (seasonal is not None or thresholds is not None) and window == WINDOW_HOURS:
            selected = apply_policy_a(selected, plan, request, seasonal or thresholds, seasonal=seasonal is not None)
            if threshold_ref := plan.get("classification_threshold_ref"):
                selected["source_refs"]["classification"]["threshold_sha256"] = threshold_ref["sha256"]
        groups[target, window][basin] = selected
    if (
        not expected_basins
        or not expected_groups
        or set(groups) != expected_groups
        or any(set(rows) != expected_basins for rows in groups.values())
    ):
        raise ValueError("Gold assessment requires a complete basin set for each target and window")

    batches = []
    for (target, window), by_basin in sorted(groups.items()):
        inputs = [by_basin[key] for key in sorted(by_basin)]
        _rank_policy_results(inputs)
        revision = digest([plan["cn_build_version"], inputs])
        context = {
            "spatial_scope_id": scope,
            "assessment_type": "CURRENT",
            "run_mode": request.run_mode,
            "as_of_time": request.as_of_time.isoformat(),
            "target_time": target.isoformat(),
            "window_hours": window,
            "configuration_id": plan["configuration_id"],
        }
        if simulation:
            context["simulation_id"] = simulation.simulation_id
        set_id = "assessment-set-" + digest([context, revision])
        rows = []
        for row in inputs:
            rows.append(
                {
                    **row,
                    **context,
                    "assessment_id": "assessment-" + digest([set_id, row["basin_id"]]),
                    "assessment_set_id": set_id,
                    "revision_id": revision,
                    "window_start": target - window * HOUR,
                    "window_end": target,
                    "target_time": target,
                    "as_of_time": request.as_of_time,
                    "observation_cutoff": _timestamp(row["observation_cutoff"]),
                    "source_refs": canonical(row["source_refs"]),
                    "coverage_by_signal": canonical(row["coverage_by_signal"]),
                    "cn_fallback": row.get("cn_fallback", False),
                    "priority_level": row.get("priority_level"),
                    "priority_rank": row.get("priority_rank"),
                    "calibration_status": row.get("calibration_status", "uncalibrated"),
                    "pipeline_run_id": set_id,
                }
            )
        batches.append(AssessmentSet(set_id, target, window, tuple(rows)))
    return tuple(batches)


def _quality(policy, set_id, snapshot_id, count, warnings, now):
    affected = {
        "assessment_scope_complete": 0,
        "assessment_domain_valid": 0,
        "assessment_signals_partial": warnings,
    }
    return tuple(
        {
            "pipeline_run_id": set_id,
            "dataset_id": OUTPUT,
            "check_phase": "pre_publish",
            "rule_id": rule.rule_id,
            "rule_version": rule.rule_version,
            "scope_key": set_id,
            "severity": rule.severity,
            "status": "failed" if affected[rule.rule_id] else "passed",
            "observed_value_json": canonical(
                {"assessed_rows": count, "affected_rows": affected[rule.rule_id]}
            ),
            "expected_value_json": None,
            "failed_row_count": affected[rule.rule_id],
            "sample_uri": None,
            "snapshot_table": OUTPUT,
            "snapshot_id": snapshot_id,
            "checked_at": now,
        }
        for rule in policy.rules
        if rule.enabled
    )


class AssessmentPublisher:
    """Commit new rows together, then record audit evidence for each set."""

    def __init__(self, catalog, policy, *, thresholds=None):
        self.catalog = catalog
        self.tables = IcebergTableStore(catalog)
        self.meta = MetaRecorder(self.tables)
        self.audit = SparkAudit(self.meta)
        self.policy = policy
        self.thresholds = thresholds

    def prepare(self, plan, candidates) -> tuple[AssessmentSet, ...]:
        seasonal = None
        if "seasonal_reference" in plan:
            table = self.catalog.load_table(tuple(REFERENCE.split(".")))
            snapshot = plan["pins"][REFERENCE]
            require_snapshot(table, snapshot, REFERENCE)
            rows = table.scan(
                snapshot_id=snapshot,
                row_filter=And(EqualTo("reference_set_id", plan["reference_set_id"]), In("basin_id", plan["basin_ids"])),
            ).to_arrow().to_pylist()
            seasonal = SeasonalReferences(plan, rows)
        return prepare_sets(plan, candidates, thresholds=self.thresholds, seasonal=seasonal)

    def _published_runs(self, set_ids):
        if not set_ids:
            return {}
        try:
            runs = self.catalog.load_table(("meta", "pipeline_runs"))
        except NoSuchTableError:
            return {}
        predicate = And(
            EqualTo("job_name", JOB), In("pipeline_run_id", set_ids), In("status", _SUCCESS)
        )
        rows = (
            runs.scan(
                row_filter=predicate,
                selected_fields=(
                    "pipeline_run_id",
                    "metrics_json",
                    "published_at",
                ),
            )
            .to_arrow()
            .to_pylist()
        )
        return {row["pipeline_run_id"]: row for row in rows if row["published_at"] is not None}

    def live_receipts(self, plan, targets, as_of_time):
        try:
            table = self.catalog.load_table(_TABLE)
        except NoSuchTableError:
            return {}
        windows = set(_plan_windows(plan))
        # A pre-migration snapshot has no simulation column.
        scope_filter = [IsNull("simulation_id")] if "simulation_id" in table.schema().column_names else []
        history = table.scan(
            row_filter=And(
                *scope_filter,
                In("target_time", targets),
                LessThanOrEqual("as_of_time", as_of_time),
                EqualTo("run_mode", "operational"),
                EqualTo("assessment_type", "CURRENT"),
                In("window_hours", windows),
                EqualTo("configuration_id", plan["configuration_id"]),
                EqualTo("spatial_scope_id", assessment_scope_id(
                    plan["basin_version"], plan["basin_ids"],
                )),
            ),
            selected_fields=("assessment_set_id", "as_of_time", "target_time", "window_hours"),
        ).to_arrow().to_pylist()
        sets = {
            (row["as_of_time"], row["target_time"], row["window_hours"], row["assessment_set_id"])
            for row in history
        }
        audited = self._published_runs({set_id for _, _, _, set_id in sets})
        receipts = defaultdict(dict)
        for _, target, window, set_id in sorted(
            (item for item in sets if item[3] in audited),
            key=lambda item: (item[0], audited[item[3]]["published_at"], item[3]),
        ):
            metrics = json.loads(audited[set_id]["metrics_json"] or "{}")
            snapshot_id = metrics.get("output_snapshots", {}).get(OUTPUT)
            if snapshot_id and table.snapshot_by_id(int(snapshot_id)) is not None:
                receipts[target][window] = metrics.get("build_metadata", {}).get("live_input_receipt")
        return {
            target: per_window[min(windows)] for target, per_window in receipts.items()
            if per_window.keys() == windows and len(set(per_window.values())) == 1
        }

    def _prior_revisions(self, table, batches):
        sample = batches[0].rows[0]
        operational = sample["run_mode"] == "operational"
        as_of_filter = LessThanOrEqual if operational else EqualTo
        predicate = And(
            In("target_time", [batch.target for batch in batches]),
            In("window_hours", [batch.window_hours for batch in batches]),
            as_of_filter("as_of_time", sample["as_of_time"]),
            (EqualTo("simulation_id", sample["simulation_id"])
             if sample.get("simulation_id") else IsNull("simulation_id")),
            *(
                EqualTo(field, sample[field])
                for field in _HISTORY_CONTEXT
            ),
        )
        history = (
            table.scan(
                row_filter=predicate,
                selected_fields=(
                    "assessment_id",
                    "assessment_set_id",
                    "target_time",
                    "window_hours",
                    "basin_id",
                    "as_of_time",
                ),
            )
            .to_arrow()
            .to_pylist()
        )
        incoming = {batch.set_id for batch in batches}
        audit = self._published_runs({row["assessment_set_id"] for row in history} - incoming)
        prior = {}
        for row in sorted(
            history,
            key=lambda item: (
                item["as_of_time"],
                (audit.get(item["assessment_set_id"]) or {}).get("published_at")
                or datetime.min.replace(tzinfo=UTC),
                item["assessment_set_id"],
            ),
        ):
            if row["assessment_set_id"] in audit:
                prior[row["target_time"], row["window_hours"], row["basin_id"]] = row["assessment_id"]
        return prior

    def publish(self, plan, candidates, *, orchestrator_run_id, registry_rows=()):
        return self.publish_many(
            ((plan, candidates),), orchestrator_run_id=orchestrator_run_id,
            registry_rows=registry_rows,
        )

    def publish_many(self, publications, *, orchestrator_run_id, registry_rows=(),
                     require_complete_3h=False):
        """Publish all completed targets in one assessment context."""
        started = monotonic()
        prepared = [
            (batch, plan) for plan, candidates in publications
            for batch in self.prepare(plan, candidates)
        ]
        if require_complete_3h:
            eligible = {
                batch.target for batch, _ in prepared if batch.window_hours == WINDOW_HOURS
                and any(has_complete_signals(row) for row in batch.rows)
            }
            prepared = [(batch, plan) for batch, plan in prepared if batch.target in eligible]
        if not prepared:
            return {"status": "skipped", "sets": []}
        batches = [batch for batch, _ in prepared]
        context_fields = (*_HISTORY_CONTEXT, "as_of_time", "simulation_id")
        context = tuple(batches[0].rows[0].get(key) for key in context_fields)
        if any(tuple(batch.rows[0].get(key) for key in context_fields) != context for batch in batches):
            raise ValueError("Gold publish batch must share one assessment context")
        if len({(batch.target, batch.window_hours) for batch in batches}) != len(batches):
            raise ValueError("Gold publish batch has duplicate target-window pairs")
        by_target = defaultdict(list)
        for batch, plan in prepared:
            by_target[batch.target].append((batch, plan))
        groups = {}
        group_context = [value.isoformat() if isinstance(value, datetime) else value for value in context]
        for target, members in by_target.items():
            if len(members) < 2:
                continue
            # The set IDs alone do not include every pinned input of the plan.
            inputs = [digest([
                plan["pins"], plan["cn_build_version"], plan["config_hash"],
                plan.get("reference_set_id"), plan.get("classification_threshold_ref"),
            ]) for _, plan in members]
            if len(set(inputs)) == 1:
                members_by_window = {str(batch.window_hours): batch.set_id for batch, _ in members}
                groups[target] = {
                    "id": digest([group_context, target.isoformat(), inputs[0], members_by_window]),
                    "sets": members_by_window,
                }
        table = self.tables.ensure_table(_TABLE)
        table.refresh()
        audited = self._published_runs({batch.set_id for batch in batches})
        existing = defaultdict(list)
        for row in (
            table.scan(row_filter=In("assessment_set_id", [batch.set_id for batch in batches]))
            .to_arrow()
            .to_pylist()
        ):
            existing[row["assessment_set_id"]].append(row)
        prior = self._prior_revisions(table, batches)
        now = datetime.now(UTC)
        schema = table_schema(_TABLE)
        payloads = {}
        skip = {}
        for batch in batches:
            present = sorted(existing[batch.set_id], key=lambda row: row["basin_id"])
            by_id = {row["assessment_id"]: row for row in present}
            data = pa.Table.from_pylist(
                [
                    {
                        **row,
                        "published_at": by_id.get(row["assessment_id"], {}).get(
                            "published_at", now
                        ),
                        "supersedes_id": (
                            by_id[row["assessment_id"]]["supersedes_id"]
                            if row["assessment_id"] in by_id
                            else prior.get((batch.target, batch.window_hours, row["basin_id"]))
                        ),
                    }
                    for row in batch.rows
                ],
                schema=schema,
            )
            if present and present != data.to_pylist():
                raise ValueError(
                    f"immutable assessment set contains conflicting rows: {batch.set_id}"
                )
            if batch.set_id in audited:
                metrics = json.loads(audited[batch.set_id]["metrics_json"] or "{}")
                snapshot_id = metrics.get("output_snapshots", {}).get(OUTPUT)
                if present and snapshot_id and table.snapshot_by_id(int(snapshot_id)):
                    skip[batch.set_id] = int(snapshot_id)
            if batch.set_id not in skip:
                payloads[batch.set_id] = data
        new_payloads = [data for set_id, data in payloads.items() if not existing[set_id]]
        if payloads:
            for row in registry_rows:
                self.meta.register_dataset(row)
        if new_payloads:
            table.append(pa.concat_tables(new_payloads))
            table.refresh()
        snapshot = table.current_snapshot()
        write_seconds = monotonic() - started
        rows_published = []
        audit_results = []
        manifest_count = len(snapshot.manifests(table.io)) if payloads else 0
        for batch, plan in prepared:
            snapshot_id = skip.get(batch.set_id) or snapshot.snapshot_id
            if batch.set_id in payloads:
                request = SparkAuditRequest(
                    pipeline_run_id=batch.set_id,
                    orchestrator_run_id=orchestrator_run_id,
                    job_name=JOB,
                    build_signature=batch.set_id.rsplit("-", 1)[1],
                    config_hash=plan["config_hash"],
                    policy_id=self.policy.policy_id,
                    algorithm_version=plan["config"]["algorithm_version"],
                    input_snapshots=tuple(
                        PinnedSnapshot(name, sid) for name, sid in sorted(plan["pins"].items())
                    ),
                    required_outputs=(OUTPUT,),
                    started_at=now,
                    build_metadata={
                        "assessment_set_id": batch.set_id,
                        "target_time": batch.target.isoformat(),
                        "window_hours": batch.window_hours,
                        "run_mode": batch.rows[0]["run_mode"],
                        "scope_id": batch.rows[0]["spatial_scope_id"],
                        "is_full_scope": plan["is_full_scope"],
                        "configuration_id": plan["configuration_id"],
                        **({"assessment_group": groups[batch.target]} if batch.target in groups else {}),
                        **({"rainfall_source_policy": plan["rainfall_source_policy"]}
                           if "rainfall_source_policy" in plan else {}),
                        **({"classification_threshold_ref": plan["classification_threshold_ref"]}
                           if plan.get("classification_threshold_ref") else {}),
                        **(
                            {"reference_set_id": plan["reference_set_id"]}
                            if plan.get("reference_set_id") else {}
                        ),
                        **({"selection_end": plan["seasonal_reference"]["selection_end"]}
                           if "seasonal_reference" in plan else {}),
                        **({"live_pdir": plan["live_pdir"]} if "live_pdir" in plan else {}),
                        **plan.get("simulation", {}),
                        **(
                            {"live_input_receipt": plan["live_input_receipt"]}
                            if "live_input_receipt" in plan else {}
                        ),
                    },
                )
                warnings = sum(row["data_status"] != "OK" for row in batch.rows)
                published = PublishedSnapshot(
                    OUTPUT, snapshot_id, len(batch.rows), manifest_count,
                )
                audit_results.append(SparkAuditSuccess(
                    request, (published,), _quality(
                        self.policy, batch.set_id, snapshot_id, len(batch.rows), warnings, now,
                    ),
                ))
            rows_published.append(
                {
                    "assessment_set_id": batch.set_id,
                    "target_time": batch.target.isoformat(),
                    "window_hours": batch.window_hours,
                    "snapshot_id": snapshot_id,
                    "row_count": len(batch.rows),
                    "scope_id": batch.rows[0]["spatial_scope_id"],
                    "is_full_scope": plan["is_full_scope"],
                    "run_mode": batch.rows[0]["run_mode"],
                    **({"graph_version": plan["live_pdir"]["graph_version"]} if "live_pdir" in plan else {}),
                    **plan.get("simulation", {}),
                }
            )
        if audit_results:
            self._audit_batch(audit_results)
        _LOG.info(
            "gold_assessment_publish sets=%s audited_sets=%s appended_rows=%s "
            "plan_and_write_seconds=%.3f audit_seconds=%.3f",
            len(batches), len(audit_results), sum(data.num_rows for data in new_payloads),
            write_seconds, monotonic() - started - write_seconds,
        )
        return {"status": "succeeded" if payloads else "skipped", "sets": rows_published}

    def _audit_batch(self, results: list[SparkAuditSuccess]) -> None:
        requests = [result.request for result in results]
        self.audit.start_batch(requests)
        try:
            self.audit.finalize_success_batch(results)
        except Exception as error:
            try:
                published = self._published_runs({request.pipeline_run_id for request in requests})
                missing = [request for request in requests if request.pipeline_run_id not in published]
                if missing:
                    self.audit.finalize_failure_batch(
                        missing, f"assessment_audit_{type(error).__name__.lower()}"
                    )
            except Exception as audit_error:  # noqa: BLE001 - preserve the original failure.
                error.add_note(f"Gold failure audit also failed: {audit_error}")
            raise
