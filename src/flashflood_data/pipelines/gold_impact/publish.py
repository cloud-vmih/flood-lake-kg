"""Keep Gold impact snapshots and coverage invisible until a release is audited."""

import json
import re
from collections import Counter
from dataclasses import replace
from datetime import UTC, datetime
from hashlib import sha256
from math import isfinite
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
from pyiceberg.exceptions import (
    CommitFailedException,
    CommitStateUnknownException,
    NoSuchTableError,
)
from pyiceberg.expressions import And, EqualTo, IsNull

from flashflood_data.pipelines.gold_impact.coverage import (
    DIRECTIONS,
    KEY_COLUMNS,
    coverage_key,
    coverage_keys,
    verified_coverage,
)
from flashflood_data.pipelines.gold_impact.models import ReleaseInputs, check_mode
from flashflood_data.shared.gold_impact_tables import (
    ACCESSIBILITY,
    BASIN_IMPACT,
    GOLD_IMPACT_KEYS,
    IMPACT_TABLES,
    RELEASE,
    ROAD_IMPACT,
)
from flashflood_data.shared.metadata.service import MetaRecorder
from flashflood_data.shared.spark.audit import SparkAudit, SparkAuditRequest
from flashflood_data.shared.spark.models import PinnedSnapshot, PublishedSnapshot
from flashflood_data.storage.iceberg import require_snapshot
from flashflood_data.storage.iceberg_schemas import table_schema
from flashflood_data.storage.iceberg_tables import IcebergTableStore
from flashflood_data.storage.object_store import ObjectPublisher

JOB = "gold_impact_and_publish"
POLICY_PATH = Path("config/quality/gold_impact.yaml")
_TIMES = ("as_of_time", "road_status_time", "freshness_deadline", "published_at")
_JSON_FIELDS = {
    "assessment_window_refs", "coverage_summary", "evidence_refs", "input_snapshot_refs", "output_snapshot_refs",
}
_CONTEXT = ("scope_id", "run_mode", "product_view")
_RUN_SUCCESS = {"succeeded", "succeeded_with_warning"}
_BASIN_STATUSES = {
    "POTENTIAL_EXPOSURE", "VERIFIED_FOOTPRINT_EXPOSURE", "REVIEW_DOWNSTREAM", "NOT_FLAGGED",
    "UNKNOWN",
}
_ACCESS_STATUSES = {
    "REACHABLE", "DETOUR", "POTENTIAL_LOSS_OF_ACCESS", "BASELINE_DISCONNECTED", "UNKNOWN_SCOPE",
}
_HAZARD_FLAGS = {"AVOID_BY_POLICY", "POTENTIAL_EXPOSURE", "UNKNOWN"}
_FIELD_STATES = {None, "OPEN", "RESTRICTED", "CONFIRMED_CLOSED"}
_NUMERIC_DOMAINS = {
    BASIN_IMPACT: (
        "population_estimate", "population_coverage_ratio", "facility_count", "crossing_count",
        "road_length_m",
    ),
    ROAD_IMPACT: ("coverage_ratio",),
    ACCESSIBILITY: (
        "baseline_distance_m", "candidate_distance_m", "baseline_travel_time_s",
        "candidate_travel_time_s",
    ),
}


def _json(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _timestamp(value):
    if isinstance(value, str):
        value = datetime.fromisoformat(value)
    if value is None or value.utcoffset() is None:
        raise ValueError("Gold Impact requires timezone-aware timestamps")
    return value.astimezone(UTC)


def _digest(value):
    return sha256(_json(value).encode()).hexdigest()


def _table_name(table_id):
    return ".".join(table_id)


def _encode_row(table_id, source, schema=None):
    row = dict(source)
    if schema is None:
        schema = table_schema(table_id)
    for field in schema:
        value = row.get(field.name)
        if value is None:
            if not field.nullable:
                raise ValueError(f"{_table_name(table_id)} requires {field.name}")
            continue
        if field.name in _JSON_FIELDS:
            row[field.name] = _json(json.loads(value) if isinstance(value, str) else value)
        elif pa.types.is_timestamp(field.type):
            row[field.name] = _timestamp(value)
        elif field.name == "target_times":
            row[field.name] = [_timestamp(target) for target in value]
    return row


def _manifest_document(row):
    result = dict(row)
    if result.get("simulation_id") is None:
        result.pop("simulation_id", None)
    for field in _JSON_FIELDS & result.keys():
        if result[field] is not None:
            result[field] = json.loads(result[field])
    if result.get("assessment_window_refs") is None:
        result.pop("assessment_window_refs", None)
    for field in _TIMES:
        result[field] = result[field].isoformat()
    result["target_times"] = [value.isoformat() for value in result["target_times"]]
    return result


def _row_key(table_id, row):
    key = tuple(row[name] for name in GOLD_IMPACT_KEYS[table_id])
    if any(value is None or value == "" for value in key):
        raise ValueError(f"Invalid {_table_name(table_id)} business key")
    return key


def _road_key(row):
    return (
        row["target_time"].isoformat(),
        row["road_edge_id"],
        row["direction"],
        row["vehicle_profile_id"],
    )


def _validate_row(table_id, row, inputs):
    for field in _NUMERIC_DOMAINS[table_id]:
        value = row.get(field)
        if value is not None and (
            not isfinite(value) or value < 0 or ("ratio" in field and value > 1)
        ):
            raise ValueError(f"Invalid Gold Impact {field}")
    if table_id == BASIN_IMPACT:
        if row["basin_version"] != inputs["basin_version"] or row["impact_status"] not in _BASIN_STATUSES:
            raise ValueError("Invalid Gold Impact basin version or status")
    elif table_id == ROAD_IMPACT:
        if (
            row["road_version"] != inputs["road_version"]
            or row["routing_policy_id"] != inputs["routing_policy_id"]
            or row["direction"] not in DIRECTIONS
            or row.get("field_status") not in _FIELD_STATES
            or set(row["hazard_flags"]) - _HAZARD_FLAGS
        ):
            raise ValueError("Invalid Gold Impact directional road state")
    elif (
        row["access_status"] not in _ACCESS_STATUSES
        or row["comparison_metric"] not in {"distance_m", "travel_time_s"}
    ):
        raise ValueError("Invalid Gold Impact accessibility state")


def _output_payloads(inputs, outputs):
    if set(outputs) != {_table_name(table_id) for table_id in IMPACT_TABLES}:
        raise ValueError("Gold Impact requires all three output datasets")
    targets = {_timestamp(value) for value in inputs["target_times"]}
    payloads = {}
    for table_id in IMPACT_TABLES:
        schema = table_schema(table_id)
        chunks = []
        rows = []
        seen = set()
        for candidate in outputs[_table_name(table_id)]:
            row = _encode_row(table_id, {"release_id": inputs["release_id"], **candidate}, schema)
            if row["release_id"] != inputs["release_id"] or row["target_time"] not in targets:
                raise ValueError("Gold Impact output outside release scope")
            key = _row_key(table_id, row)
            if key in seen:
                raise ValueError(f"Duplicate Gold Impact key in {_table_name(table_id)}")
            seen.add(key)
            _validate_row(table_id, row, inputs)
            rows.append(row)
            if len(rows) == 5000:
                chunks.append(pa.Table.from_pylist(rows, schema=schema))
                rows = []
        if rows or not chunks:
            chunks.append(pa.Table.from_pylist(rows, schema=schema))
        payloads[table_id] = pa.concat_tables(chunks)
    expected = {
        (_timestamp(target), basin, version)
        for target, basin, version in inputs["expected_basin_keys"]
    }
    actual = {
        _row_key(BASIN_IMPACT, row)[1:] for row in payloads[BASIN_IMPACT].to_pylist()
    }
    if not expected or actual != expected:
        raise ValueError("Gold Impact output does not cover the expected basin set")
    return payloads


def _coverage_document(inputs, coverage, payloads):
    targets = {_timestamp(value).isoformat() for value in inputs["target_times"]}
    graph_keys = coverage_keys(coverage["graph_keys"], targets)
    covered_keys = coverage_keys(coverage["covered_keys"], targets)
    road_keys, unknown_keys = set(), set()
    columns = ("target_time", "road_edge_id", "direction", "vehicle_profile_id", "hazard_flags")
    for batch in payloads[ROAD_IMPACT].select(columns).to_batches(max_chunksize=5000):
        for row in batch.to_pylist():
            key = _road_key(row)
            road_keys.add(key)
            if "UNKNOWN" in row["hazard_flags"]:
                unknown_keys.add(key)
    if not (covered_keys | road_keys) <= graph_keys or graph_keys - covered_keys != unknown_keys:
        raise ValueError("Gold Impact road coverage partition is incomplete or inconsistent")
    covered_counts = Counter((key[0], key[3]) for key in covered_keys)
    graph_counts = Counter((key[0], key[3]) for key in graph_keys)
    exception_counts = Counter((key[0], key[3]) for key in road_keys)
    supplied = coverage["coverage_summary"]
    supplied_profiles = {
        (_timestamp(item["target_time"]).isoformat(), item["vehicle_profile_id"]): item
        for item in supplied.get("by_target_profile", ())
    }
    profiles = []
    for target, profile in sorted(graph_counts.keys() | supplied_profiles.keys()):
        total = graph_counts[target, profile]
        covered = covered_counts[target, profile]
        counts = {
            "graph_arc_count": total,
            "covered_arc_count": covered,
            "unknown_arc_count": total - covered,
            "exception_row_count": exception_counts[target, profile],
        }
        supplied_profile = supplied_profiles.get((target, profile), {})
        if target not in targets or any(
            supplied_profile.get(name, count) != count for name, count in counts.items()
        ):
            raise ValueError("Gold Impact coverage summary does not match its road keys")
        profiles.append({
            **supplied_profile, "target_time": target, "vehicle_profile_id": profile, **counts,
        })
    summary = {
        **supplied,
        "graph_directions": len(graph_keys),
        "covered_directions": len(covered_keys),
        "unknown_directions": len(unknown_keys),
        "road_exception_rows": len(road_keys),
        "by_target_profile": profiles,
    }
    summary["basin_status_counts"] = dict(
        Counter(row["impact_status"] for row in payloads[BASIN_IMPACT].to_pylist())
    )
    summary["access_status_counts"] = dict(
        Counter(row["access_status"] for row in payloads[ACCESSIBILITY].to_pylist())
    )
    return summary, {
        "schema_version": "impact-coverage-v1",
        "release_id": inputs["release_id"],
        "road_version": inputs["road_version"],
        "key_columns": KEY_COLUMNS,
        "covered_keys": sorted(covered_keys),
    }


class ImpactPublisher:
    """Commit immutable rows, audit their snapshot pins and append the release last."""

    def __init__(self, catalog, object_store, policy, registry_rows=(), coverage_bucket="warehouse"):
        if policy.layer != "gold" or policy.policy_name != "gold-impact-v1":
            raise ValueError("Unexpected Gold Impact quality policy")
        self.catalog = catalog
        self.tables = IcebergTableStore(catalog)
        self.meta = MetaRecorder(self.tables)
        self.audit = SparkAudit(self.meta)
        self.policy = policy
        self.registry_rows = tuple(registry_rows)
        self.coverage = ObjectPublisher(object_store, coverage_bucket)

    def get_release(self, release_id, *, simulation_id=None):
        row = self._find_release(release_id)
        if row is None:
            return None
        check_mode(row["run_mode"], row.get("simulation_id"))
        return _manifest_document(row) if row.get("simulation_id") == simulation_id else None

    def _existing(self, inputs):
        check_mode(inputs["run_mode"], inputs.get("simulation_id"))
        if inputs.get("simulation_id"):
            ReleaseInputs.model_validate(inputs)
        row = self._find_release(inputs["release_id"])
        if row is None:
            return None
        self._check_existing(inputs, row)
        return _manifest_document(row)

    @staticmethod
    def _check_existing(inputs, row):
        identity_fields = ("fact_digest", *_CONTEXT, "graph_version", "road_version")
        if (any(row[field] != inputs[field] for field in identity_fields)
                or row.get("simulation_id") != inputs.get("simulation_id")):
            raise ValueError("Gold Impact release ID was reused for different facts")

    def _find_release(self, release_id, table=None):
        if table is None:
            try:
                table = self.catalog.load_table(RELEASE)
            except NoSuchTableError:
                return None
        rows = table.scan(row_filter=EqualTo("release_id", release_id)).to_arrow().to_pylist()
        if len(rows) > 1 or (rows and rows[0]["status"] != "PUBLISHED"):
            raise ValueError("Invalid Gold Impact manifest state")
        return rows[0] if rows else None

    def _prior_run(self, release_id):
        rows = self.tables.get_keyed_rows(
            ("meta", "pipeline_runs"), {"pipeline_run_id": release_id}, create_if_missing=False,
        )
        if len(rows) > 1 or (rows and rows[0]["job_name"] != JOB):
            raise ValueError("Invalid Gold Impact audit run identity")
        return rows[0] if rows else None

    def _audit_request(self, inputs, orchestrator_run_id):
        release = inputs["release_id"]
        digest = inputs["fact_digest"]
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,159}", release):
            raise ValueError("Invalid Gold Impact release ID")
        if not re.fullmatch(r"[0-9a-f]{64}", digest):
            raise ValueError("Invalid Gold Impact fact digest")
        pins = {}
        for ref in inputs["input_snapshot_refs"]:
            name, snapshot_id = ref["table_name"], ref["iceberg_snapshot_id"]
            if name in pins and pins[name] != snapshot_id:
                raise ValueError("Gold Impact input table must have one pinned snapshot per release")
            pins[name] = snapshot_id
        for name, snapshot_id in pins.items():
            require_snapshot(self.catalog.load_table(tuple(name.split("."))), snapshot_id, name)
        return SparkAuditRequest(
            pipeline_run_id=release,
            orchestrator_run_id=orchestrator_run_id,
            job_name=JOB,
            build_signature=digest,
            config_hash=inputs["routing_policy_id"],
            policy_id=self.policy.policy_id,
            algorithm_version="gold-impact-v1",
            input_snapshots=tuple(PinnedSnapshot(name, pin) for name, pin in sorted(pins.items())),
            required_outputs=tuple(_table_name(table) for table in IMPACT_TABLES),
            started_at=datetime.now(UTC),
            build_metadata={
                "release_id": release, "graph_version": inputs["graph_version"],
                **({"assessment_window_refs": inputs["assessment_window_refs"]}
                   if inputs.get("assessment_window_refs") else {}),
                **({key: inputs[key] for key in ("simulation_id", "sequence", "revision", "run_mode",
                                                  "assessment_set_ids", "target_times", "as_of_time")}
                   if inputs.get("simulation_id") else {}),
            },
        )

    def _commit_output(self, table_id, payload, release_id, audited_pin=None):
        table = self.tables.ensure_table(table_id)
        predicate = EqualTo("release_id", release_id)
        for _ in range(3):
            table.refresh()
            if audited_pin is not None:
                require_snapshot(table, audited_pin, _table_name(table_id))
            previous = table.scan(
                row_filter=predicate, snapshot_id=audited_pin,
            ).to_arrow()
            if previous.num_rows or audited_pin is not None:
                order = [(field, "ascending") for field in GOLD_IMPACT_KEYS[table_id]]
                if not previous.sort_by(order).equals(payload.sort_by(order)):
                    raise ValueError(f"Conflicting immutable Gold Impact output in {_table_name(table_id)}")
            elif payload.num_rows or table.current_snapshot() is None:
                try:
                    table.append(payload)
                except CommitFailedException:
                    continue
                table.refresh()
            snapshot = table.current_snapshot() if audited_pin is None else table.snapshot_by_id(audited_pin)
            return {
                "table_name": _table_name(table_id),
                "iceberg_snapshot_id": snapshot.snapshot_id,
                "row_count": payload.num_rows,
            }
        raise CommitFailedException(f"Gold Impact output conflict in {_table_name(table_id)}")

    def _write_coverage(self, release_id, document):
        with TemporaryDirectory() as directory:
            path = Path(directory) / "coverage.json"
            path.write_text(_json(document), encoding="utf-8")
            return self.coverage.publish_file(
                path, final_key=coverage_key(release_id), run_id=release_id,
                media_type="application/json",
            )

    def _fail_unpublished(self, audit_request, error):
        try:
            prior = self._prior_run(audit_request.pipeline_run_id)
            if prior is None or prior["status"] not in _RUN_SUCCESS:
                self.audit.finalize_failure(audit_request, f"impact_{type(error).__name__.lower()}")
        except Exception as audit_error:  # noqa: BLE001 - preserve the original error
            error.add_note(f"Gold Impact audit failure recording also failed: {audit_error}")

    def commit_impacts(self, inputs, outputs, coverage, *, orchestrator_run_id=None):
        release_id = inputs["release_id"]
        existing = self._existing(inputs)
        if existing is not None:
            return {"release_id": release_id, "existing": True}
        audit_request = self._audit_request(inputs, orchestrator_run_id)
        prior = self._prior_run(release_id)
        finished = prior is not None and prior["status"] in _RUN_SUCCESS
        audited_pins = json.loads(prior["metrics_json"])["output_snapshots"] if finished else {}
        try:
            payloads = _output_payloads(inputs, outputs)
            summary, document = _coverage_document(inputs, coverage, payloads)
            if not finished:
                self.audit.start(audit_request)
            for row in self.registry_rows:
                self.meta.register_dataset(row)
            coverage_object = self._write_coverage(release_id, document)
            refs = [
                self._commit_output(table_id, payload, release_id, audited_pins.get(_table_name(table_id)))
                for table_id, payload in payloads.items()
            ]
        except Exception as error:
            self._fail_unpublished(audit_request, error)
            raise
        return {
            "release_id": release_id,
            "input_digest": _digest(inputs),
            "orchestrator_run_id": orchestrator_run_id,
            "output_snapshot_refs": refs,
            "coverage_summary": summary,
            "coverage_ref": coverage_object.object_uri,
            "coverage_sha256": coverage_object.checksum,
        }

    def _published_snapshots(self, release_id, receipt):
        refs = receipt["output_snapshot_refs"]
        if [ref["table_name"] for ref in refs] != [_table_name(table_id) for table_id in IMPACT_TABLES]:
            raise ValueError("Gold Impact publication lacks complete output evidence")
        outputs = []
        for ref in refs:
            name, pin, count = ref["table_name"], ref["iceberg_snapshot_id"], ref["row_count"]
            table = self.catalog.load_table(tuple(name.split(".")))
            require_snapshot(table, pin, name)
            if table.scan(
                snapshot_id=pin, row_filter=EqualTo("release_id", release_id),
                selected_fields=("release_id",),
            ).count() != count:
                raise ValueError(f"Gold Impact snapshot count mismatch for {name}")
            outputs.append(PublishedSnapshot(name, pin, count, len(table.snapshot_by_id(pin).manifests(table.io))))
        return tuple(outputs)

    def _verify_coverage(self, inputs, receipt):
        verified_coverage(
            self.coverage, inputs["release_id"], inputs["road_version"],
            {_timestamp(value).isoformat() for value in inputs["target_times"]}, receipt,
        )

    def _quality_rows(self, release_id, outputs, receipt, now):
        summary = receipt["coverage_summary"]
        unknown = {
            _table_name(BASIN_IMPACT): summary["basin_status_counts"].get("UNKNOWN", 0),
            _table_name(ROAD_IMPACT): summary["unknown_directions"],
            _table_name(ACCESSIBILITY): summary["access_status_counts"].get("UNKNOWN_SCOPE", 0),
        }
        rows = []
        for output in outputs:
            for rule in self.policy.rules:
                if not rule.enabled:
                    continue
                affected = unknown[output.table] if rule.rule_id == "impact_coverage_partial" else 0
                rows.append({
                    "pipeline_run_id": release_id,
                    "dataset_id": output.table,
                    "check_phase": "pre_publish",
                    "rule_id": rule.rule_id,
                    "rule_version": rule.rule_version,
                    "scope_key": release_id,
                    "severity": rule.severity,
                    "status": "failed" if affected else "passed",
                    "observed_value_json": _json({"row_count": output.row_count, "affected": affected}),
                    "expected_value_json": None,
                    "failed_row_count": affected,
                    "sample_uri": None,
                    "snapshot_table": output.table,
                    "snapshot_id": output.snapshot_id,
                    "checked_at": now,
                })
        return rows

    def publish_release(self, inputs, receipt):
        release_id = inputs["release_id"]
        existing = self._existing(inputs)
        if existing is not None:
            return existing
        if receipt.get("release_id") != release_id or receipt.get("input_digest") != _digest(inputs):
            raise ValueError("Gold Impact publication receipt belongs to different inputs")
        prior = self._prior_run(release_id)
        orchestrator_run_id = prior["orchestrator_run_id"] if prior else receipt["orchestrator_run_id"]
        request = self._audit_request(inputs, orchestrator_run_id)
        if prior is not None:
            request = replace(request, started_at=prior["started_at"])
        try:
            outputs = self._published_snapshots(release_id, receipt)
            self._verify_coverage(inputs, receipt)
            if prior is None or prior["status"] not in _RUN_SUCCESS:
                self.audit.finalize_success(
                    request, outputs,
                    quality_rows=self._quality_rows(release_id, outputs, receipt, datetime.now(UTC)),
                )
            elif json.loads(prior["metrics_json"])["output_snapshots"] != {
                output.table: output.snapshot_id for output in outputs
            }:
                raise ValueError("Gold Impact receipt differs from the audited output snapshots")
            return self._append_manifest(inputs, receipt)
        except CommitStateUnknownException:
            # The release may already be visible. Preserve its successful audit for reconciliation.
            raise
        except Exception as error:
            self._fail_unpublished(request, error)
            raise

    def _append_manifest(self, inputs, receipt):
        table = self.tables.ensure_table(RELEASE)
        session = inputs.get("simulation_id")
        context = And(
            EqualTo("simulation_id", session) if session else IsNull("simulation_id"),
            *(EqualTo(name, inputs[name]) for name in _CONTEXT),
        )
        for _ in range(3):
            table.refresh()
            existing = self._find_release(inputs["release_id"], table)
            if existing is not None:
                self._check_existing(inputs, existing)
                return _manifest_document(existing)
            # Generation is allocated from the latest context on each optimistic retry.
            previous = table.scan(row_filter=context, selected_fields=("generation",)).to_arrow()
            generation = max(previous["generation"].to_pylist(), default=0) + 1
            fields = {field.name for field in table_schema(RELEASE)}
            manifest = _encode_row(RELEASE, {
                **{key: value for key, value in inputs.items() if key in fields},
                **{key: value for key, value in receipt.items() if key in fields},
                "generation": generation,
                "pipeline_run_id": inputs["release_id"],
                "published_at": datetime.now(UTC),
                "status": "PUBLISHED",
            })
            try:
                table.append(pa.Table.from_pylist([manifest], schema=table_schema(RELEASE)))
            except CommitFailedException:
                continue
            except CommitStateUnknownException as error:
                table.refresh()
                stored = self._find_release(inputs["release_id"], table)
                if stored is None:
                    raise
                self._check_existing(inputs, stored)
                fields = ("output_snapshot_refs", "coverage_ref", "coverage_sha256", "assessment_window_refs")
                if any(stored.get(key) != manifest.get(key) for key in fields):
                    raise CommitStateUnknownException("Stored Gold manifest differs from the pending commit") from error
                return _manifest_document(stored)
            return _manifest_document(manifest)
        raise CommitFailedException("Gold Impact release generation conflict")
