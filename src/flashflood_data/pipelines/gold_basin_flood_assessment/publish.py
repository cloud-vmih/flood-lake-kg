"""Assemble complete, immutable assessment sets and publish them with Meta evidence."""

import json
from collections import defaultdict
from dataclasses import dataclass
from datetime import UTC, datetime
from math import isfinite

import pyarrow as pa
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.expressions import And, EqualTo, In

from flashflood_data.pipelines.gold_basin_flood_assessment.models import (
    HOUR,
    JOB,
    OUTPUT,
    WINDOW_HOURS,
    AssessmentRequest,
    canonical,
    digest,
)
from flashflood_data.shared.metadata.service import MetaRecorder
from flashflood_data.shared.spark.audit import SparkAudit, SparkAuditRequest
from flashflood_data.shared.spark.models import PinnedSnapshot, PublishedSnapshot
from flashflood_data.storage.iceberg_schemas import table_schema
from flashflood_data.storage.iceberg_tables import IcebergTableStore

_TABLE = tuple(OUTPUT.split("."))
_SUCCESS = ("succeeded", "succeeded_with_warning")
_SIGNALS = ("rainfall_mm", "excess_rainfall_mm", "runoff_mm")


@dataclass(frozen=True)
class AssessmentSet:
    set_id: str
    target: datetime
    rows: tuple[dict, ...]


def _timestamp(value):
    value = datetime.fromisoformat(value) if isinstance(value, str) else value
    if value is not None and (value.tzinfo is None or value.utcoffset() is None):
        raise ValueError("Gold output time requires a timezone")
    return None if value is None else value.astimezone(UTC)


def _candidate(row):
    target = _timestamp(row["target_time"])
    cutoff = _timestamp(row.get("observation_cutoff"))
    if target is None or (cutoff is not None and cutoff > target):
        raise ValueError("Gold assessment time domain is invalid")
    for signal in _SIGNALS:
        value = row[signal]
        if value is not None and (not isfinite(value) or value < 0):
            raise ValueError(f"Gold assessment signal outside domain: {signal}")
    available = sum(row[signal] is not None for signal in _SIGNALS)
    status = "NO_DATA" if not available else "OK" if available == len(_SIGNALS) else "PARTIAL"
    if row["data_status"] != status or row["quality_status"] not in {"passed", "warning"}:
        raise ValueError("Gold assessment status does not match signal availability")
    for name in ("cn_base", "cn_selected"):
        value = row.get(name)
        if value is not None and (not isfinite(value) or not 0 < value <= 100):
            raise ValueError(f"Gold Curve Number outside domain: {name}")
    if not all(isinstance(row[name], dict) for name in ("source_refs", "coverage_by_signal")):
        raise ValueError("Gold assessment requires structured coverage and source references")
    return {
        **row,
        "target_time": target.isoformat(),
        "observation_cutoff": cutoff.isoformat() if cutoff is not None else None,
        "reason_codes": sorted({*row["reason_codes"], "THRESHOLD_UNCALIBRATED"}),
        "quality_status": "warning" if status != "OK" else row["quality_status"],
    }


def prepare_sets(plan, candidates) -> tuple[AssessmentSet, ...]:
    """Hash the whole selected basin set, independently from order and snapshot metadata."""
    request = AssessmentRequest.model_validate(plan["request"])
    expected_basins = set(plan["basin_ids"])
    scope = "basins-" + digest([plan["basin_version"], sorted(expected_basins)])[:24]
    groups = defaultdict(dict)
    for row in candidates:
        selected = _candidate(row)
        target = _timestamp(selected["target_time"])
        basin = selected["basin_id"]
        if basin in groups[target]:
            raise ValueError(f"duplicate Gold assessment candidate for {basin} at {target}")
        if selected["basin_version"] != plan["basin_version"]:
            raise ValueError("Gold assessment candidate uses a different basin version")
        groups[target][basin] = selected
    if (
        not expected_basins
        or set(groups) != set(request.targets)
        or any(set(rows) != expected_basins for rows in groups.values())
    ):
        raise ValueError("Gold assessment requires a complete basin set for each requested target")

    batches = []
    for target, by_basin in sorted(groups.items()):
        inputs = [by_basin[key] for key in sorted(by_basin)]
        revision = digest([plan["cn_build_version"], inputs])
        context = {
            "spatial_scope_id": scope,
            "assessment_type": "CURRENT",
            "run_mode": request.run_mode,
            "as_of_time": request.as_of_time.isoformat(),
            "target_time": target.isoformat(),
            "window_hours": WINDOW_HOURS,
            "configuration_id": plan["configuration_id"],
        }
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
                    "window_start": target - WINDOW_HOURS * HOUR,
                    "window_end": target,
                    "target_time": target,
                    "as_of_time": request.as_of_time,
                    "observation_cutoff": _timestamp(row["observation_cutoff"]),
                    "source_refs": canonical(row["source_refs"]),
                    "coverage_by_signal": canonical(row["coverage_by_signal"]),
                    "cn_fallback": row.get("cn_fallback", False),
                    "priority_level": None,
                    "priority_rank": None,
                    "calibration_status": "uncalibrated",
                    "pipeline_run_id": set_id,
                }
            )
        batches.append(AssessmentSet(set_id, target, tuple(rows)))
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

    def __init__(self, catalog, policy):
        self.catalog = catalog
        self.tables = IcebergTableStore(catalog)
        self.meta = MetaRecorder(self.tables)
        self.audit = SparkAudit(self.meta)
        self.policy = policy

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

    def _prior_revisions(self, table, batches):
        sample = batches[0].rows[0]
        predicate = And(
            In("target_time", [batch.target for batch in batches]),
            *(
                EqualTo(field, sample[field])
                for field in (
                    "spatial_scope_id",
                    "configuration_id",
                    "as_of_time",
                    "run_mode",
                    "assessment_type",
                    "window_hours",
                )
            ),
        )
        history = (
            table.scan(
                row_filter=predicate,
                selected_fields=(
                    "assessment_id",
                    "assessment_set_id",
                    "target_time",
                    "basin_id",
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
                (audit.get(item["assessment_set_id"]) or {}).get("published_at")
                or datetime.min.replace(tzinfo=UTC),
                item["assessment_set_id"],
            ),
        ):
            if row["assessment_set_id"] in audit:
                prior[row["target_time"], row["basin_id"]] = row["assessment_id"]
        return prior

    def publish(self, plan, candidates, *, orchestrator_run_id, registry_rows=()):
        batches = prepare_sets(plan, candidates)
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
                            else prior.get((batch.target, row["basin_id"]))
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
        pins = tuple(PinnedSnapshot(name, sid) for name, sid in sorted(plan["pins"].items()))
        rows_published = []
        for batch in batches:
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
                    input_snapshots=pins,
                    required_outputs=(OUTPUT,),
                    started_at=now,
                    build_metadata={
                        "assessment_set_id": batch.set_id,
                        "target_time": batch.target.isoformat(),
                        "run_mode": "retrospective",
                        "configuration_id": plan["configuration_id"],
                    },
                )
                self.audit.start(request)
                warnings = sum(row["data_status"] != "OK" for row in batch.rows)
                published = PublishedSnapshot(
                    OUTPUT,
                    snapshot_id,
                    len(batch.rows),
                    len(snapshot.manifests(table.io)),
                )
                try:
                    self.audit.finalize_success(
                        request,
                        (published,),
                        quality_rows=_quality(
                            self.policy,
                            batch.set_id,
                            snapshot_id,
                            len(batch.rows),
                            warnings,
                            now,
                        ),
                    )
                except Exception as error:
                    try:
                        self.audit.finalize_failure(
                            request, f"assessment_audit_{type(error).__name__.lower()}"
                        )
                    except Exception as audit_error:  # noqa: BLE001 - preserve the original failure.
                        error.add_note(f"Gold failure audit also failed: {audit_error}")
                    raise
            rows_published.append(
                {
                    "assessment_set_id": batch.set_id,
                    "target_time": batch.target.isoformat(),
                    "snapshot_id": snapshot_id,
                    "row_count": len(batch.rows),
                }
            )
        return {"status": "succeeded" if payloads else "skipped", "sets": rows_published}
