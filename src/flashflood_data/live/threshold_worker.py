"""Calculate the provisional PDIR rainfall policy once per basin scope."""

import json
import logging
from collections import defaultdict
from datetime import UTC, datetime
from hashlib import sha256
from math import fsum, isfinite
from time import monotonic

from flashflood_data.live.grid_cache import publish_trial, retain_trial_rain, trial_rain_keys
from flashflood_data.live.threshold_policy import rainfall_excess_decision
from flashflood_data.pipelines.gold_basin_flood_assessment.storm import HOUR, trace_storm
from flashflood_data.pipelines.gold_scs_cn_reference.models import RAIN_WINDOWS, VIETNAM
from flashflood_data.serving.trino import ServingUnavailable, sql_text, weather_snapshot

_LOG = logging.getLogger(__name__)
_LOOKBACK = 3
_FRESHNESS = 3 * HOUR
_GRAPH_QUERY = """
MATCH (g:KG_GRAPH_VERSION {scope_id: $scope, basin_version: $basin_version, status: 'READY'})
WITH g ORDER BY g.published_at DESC, g.graph_version DESC LIMIT 1
UNWIND $basins AS basin_id
OPTIONAL MATCH (a:BasinNode {graph_version: g.graph_version, basin_id: basin_id})
    -[flow:FLOWS_TO]->(b:BasinNode {graph_version: g.graph_version})
WHERE flow.graph_version = g.graph_version
RETURN g.graph_version AS graph_version, a.basin_id AS upstream, b.basin_id AS downstream
"""


def _sql_time(value):
    return f"from_iso8601_timestamp({sql_text(value.isoformat())})"


def _comparison(value, threshold):
    return {"value_mm": value, "threshold_mm": threshold,
            "exceeds": None if value is None or threshold is None else value >= threshold}


def _rainfall(rain, end, thresholds):
    signals = {}
    for width in RAIN_WINDOWS:
        values = [rain.get(end - i * HOUR) for i in range(width)]
        total = fsum(row["value"] for row in values) if None not in values else None
        signals[str(width)] = _comparison(total, thresholds.get(f"rain_{width}h_mm"))
    return signals


def assess_scope(reference, target, rain_by_basin, curve_numbers, links):
    """Use the calibration's SCS–CN state kernel and direct graph edges for context."""
    warmup_start = target - reference["warmup_hours"] * HOUR
    hours = [warmup_start + i * HOUR for i in range(1, reference["warmup_hours"] + 1)]
    upstream_hits = {}
    results = {}
    for basin, thresholds in reference["thresholds"].items():
        rain = rain_by_basin.get(basin, {})
        rainfall = _rainfall(rain, target, thresholds)
        cn = curve_numbers.get(basin)
        excess = None
        if cn is not None:
            trace = trace_storm(
                hours, rain, basin_id=basin, basin_version=reference["basin_version"],
                cn_evidence=cn, dry_gap_hours=reference["dry_gap_hours"],
                initial_abstraction_ratio=reference["initial_abstraction_ratio"],
            )
            tail = [trace[end] for end in hours[-3:]]
            if all(state.excess_mm is not None and state.evidence_since > warmup_start for state in tail):
                excess = fsum(state.excess_mm for state in tail)
        excess_signal = _comparison(excess, thresholds.get("excess_3h_mm"))
        decisions = rainfall_excess_decision(
            {width: signal["exceeds"] for width, signal in rainfall.items()}, excess_signal["exceeds"],
        )
        results[basin] = {
            "rainfall": rainfall, "excess": excess_signal, "rainfall_excess_policy": decisions,
            "confidence": {"OK": "COMPLETE", "PARTIAL": "PARTIAL", "NO_DATA": "NO_DATA"}[
                decisions["policy_data_status"]
            ],
            "upstream": [],
        }
        if links:
            upstream_hits[basin] = []
            for i in range(_LOOKBACK + 1):
                end = target - i * HOUR
                signals = rainfall if i == 0 else _rainfall(rain, end, thresholds)
                for width, signal in signals.items():
                    if signal["exceeds"]:
                        upstream_hits[basin].append({
                            "basin_id": basin, "window_hours": int(width), "window_end": end.isoformat(), **signal,
                        })
    for downstream, upstream in links.items():
        if downstream in results:
            results[downstream]["upstream"] = [
                hit for basin in upstream for hit in upstream_hits.get(basin, ())
            ]
    return results


class TrialWorker:
    def __init__(self, reference, trino, graph, *, load_reference=None):
        self.reference = reference
        self.load_reference = load_reference
        self.trino = trino
        self.graph = graph
        self.curve_numbers = None
        self.graph_version = None
        self.links = {}
        self.graph_refresh = 0

    def _curve_numbers(self):
        if self.curve_numbers is None:
            ref = self.reference
            rows = self.trino.query(f"""
                SELECT basin_id, cn_build_version, cn_ii, coverage_fraction, quality_status
                FROM lakehouse.silver.basin_curve_number FOR VERSION AS OF {int(ref["cn_snapshot"])}
                WHERE basin_version = {sql_text(ref["basin_version"])}
                  AND cn_build_version = {sql_text(ref["cn_build_version"])}
                  AND coverage_fraction BETWEEN {float(ref["minimum_cn_coverage"])} AND 1
                  AND quality_status IN ('passed', 'warning') AND cn_ii > 0 AND cn_ii <= 100
            """, max_rows=len(ref["thresholds"]))
            self.curve_numbers = {str(row["basin_id"]): row for row in rows}
        return self.curve_numbers

    def _graph(self):
        if self.graph is None or monotonic() < self.graph_refresh:
            return
        from neo4j import Query
        from neo4j.exceptions import DriverError, Neo4jError

        self.graph_refresh = monotonic() + 120
        try:
            with self.graph.session(database="neo4j") as session:
                rows = session.run(
                    Query(_GRAPH_QUERY, timeout=5),
                    scope=self.reference["scope_id"], basin_version=self.reference["basin_version"],
                    basins=list(self.reference["thresholds"]),
                ).data()
        except (DriverError, Neo4jError, OSError) as error:
            self.graph_version, self.links = None, {}
            self.graph_refresh = monotonic() + 15
            _LOG.warning("Live threshold could not read upstream graph error=%s code=%s",
                         type(error).__name__, getattr(error, "code", None))
            return
        self.graph_version = rows[0]["graph_version"] if rows else None
        links = defaultdict(set)
        for row in rows:
            if row["upstream"] is not None:
                links[str(row["downstream"])].add(str(row["upstream"]))
        self.links = {basin: sorted(neighbors) for basin, neighbors in links.items()}

    def _silver_rain(self, hours, now):
        if not hours:
            return None, []
        snapshot = weather_snapshot(self.trino)
        if snapshot is None:
            return None, []
        source, product, grid = map(sql_text, self.reference["profiles"]["rain_1h_mm"])
        rows = self.trino.query(f"""
            WITH ranked AS (
                SELECT basin_id, window_end, value, valid_coverage_fraction AS coverage,
                    available_at, source_slice_id,
                    row_number() OVER (PARTITION BY basin_id, window_end
                        ORDER BY available_at DESC, source_revision DESC, source_slice_id DESC) AS revision_rank
                FROM lakehouse.silver.basin_weather_value FOR VERSION AS OF {snapshot}
                WHERE basin_version = {sql_text(self.reference["basin_version"])}
                  AND source_id = {source} AND source_product = {product} AND source_grid_version = {grid}
                  AND variable = 'precipitation' AND unit = 'mm' AND vertical_level = 'surface'
                  AND value_kind = 'interval_sum' AND model_run_time IS NULL AND valid_time = window_end
                  AND valid_time BETWEEN {_sql_time(min(hours))} AND {_sql_time(max(hours))}
                  AND window_end IN ({", ".join(map(_sql_time, hours))})
                  AND window_end = date_add('hour', 1, window_start)
                  AND available_at <= {_sql_time(now)}
            )
            SELECT basin_id, to_iso8601(at_timezone(window_end, 'UTC')) AS window_end, value, coverage,
                to_iso8601(at_timezone(available_at, 'UTC')) AS available_at, source_slice_id
            FROM ranked WHERE revision_rank = 1 ORDER BY window_end, basin_id
        """, max_rows=len(hours) * len(self.reference["thresholds"]))
        return str(snapshot), rows

    def _matching(self, document):
        return (
            document["basin_version"] == self.reference["basin_version"]
            and [document["source"], document["product"], document["source_grid_version"]]
            == self.reference["profiles"]["rain_1h_mm"]
        )

    def _rain(self, redis, target, now):
        hours = [target - delta * HOUR for delta in range(self.reference["warmup_hours"])]
        rain = defaultdict(dict)
        evidence = []
        missing = []

        def add(basin, end, value, coverage):
            if (basin in self.reference["thresholds"] and value is not None and isfinite(value)
                    and value >= 0 and coverage is not None
                    and self.reference["minimum_weather_coverage"] <= coverage <= 1):
                rain[basin][end] = {"source_id": "pdir_now", "value": value, "window_end": end.isoformat()}

        cached = redis.mget([trial_rain_keys(self.reference["scope_id"], end) for end in hours])
        for end, payload in zip(hours, cached, strict=True):
            if payload is None:
                missing.append(end)
                continue
            document = json.loads(payload)
            if not self._matching(document) or datetime.fromisoformat(document["available_at"]) > now:
                missing.append(end)
                continue
            evidence.append({
                "window_end": end.isoformat(), "event_id": document["event_id"],
                "object_id": document["object_id"], "available_at": document["available_at"],
                "weight_snapshot_id": document["weight_snapshot_id"],
            })
            for basin, row in document["windows"][0]["basins"].items():
                add(basin, end, row["value_mm"], row["coverage"])

        snapshot = None
        silver_evidence = set()
        try:
            snapshot, rows = self._silver_rain(missing, now)
        except ServingUnavailable:
            _LOG.warning("Live threshold could not read audited PDIR history")
        else:
            for row in rows:
                add(str(row["basin_id"]), datetime.fromisoformat(row["window_end"]), row["value"], row["coverage"])
                silver_evidence.add((row["window_end"], row["source_slice_id"], row["available_at"]))
        return rain, evidence, snapshot, sorted(silver_evidence)

    def process(self, redis, document, *, now=None):
        if document["scope_id"] != self.reference["scope_id"] or not self._matching(document):
            return "NO_REFERENCE"
        now = now or datetime.now(UTC)
        hour = now.replace(minute=0, second=0, microsecond=0)
        available = datetime.fromisoformat(document["available_at"])
        if available > now:
            return "FUTURE"
        keep = (self.reference["warmup_hours"] + _LOOKBACK) * HOUR + _FRESHNESS
        for window in document["windows"]:
            end = datetime.fromisoformat(window["window_end"])
            if (window["variable"] == "precipitation" and hour - keep < end <= hour
                    and end - datetime.fromisoformat(window["window_start"]) == HOUR
                    and not (end.minute or end.second or end.microsecond)):
                status = retain_trial_rain(redis, document, window, end + keep)
                if status == "CONFLICT":
                    _LOG.warning("Live threshold rainfall has conflicting revision evidence event_id=%s window_end=%s",
                                 document["event_id"], end.isoformat())
        if now.astimezone(VIETNAM).month not in self.reference["months"]:
            return "OUT_OF_SEASON"
        if self.load_reference is not None:
            self.reference = self.load_reference()
            self.load_reference = None

        recent = [hour - delta * HOUR for delta in range(3)]
        payloads = redis.mget([trial_rain_keys(document["scope_id"], end) for end in recent])
        current = next(((end, json.loads(payload)) for end, payload in zip(recent, payloads, strict=True)
                        if payload and end + _FRESHNESS > now), None)
        if current is None:
            return "NO_DATA"
        target, observation = current
        if target.astimezone(VIETNAM).month not in self.reference["months"]:
            return "OUT_OF_SEASON"
        if not self._matching(observation):
            return "NO_REFERENCE"
        rain, evidence, snapshot, silver_evidence = self._rain(redis, target, now)
        try:
            cn = self._curve_numbers()
        except ServingUnavailable:
            _LOG.warning("Live threshold could not read pinned Curve Number values")
            cn = {}
        self._graph()
        result = {
            "status": "EXPERIMENTAL", "publication": "PROVISIONAL", "scope_id": document["scope_id"],
            "source": document["source"], "source_product": document["product"],
            "source_grid_version": document["source_grid_version"], "basin_version": document["basin_version"],
            "target_time": target.isoformat(), "threshold_version": self.reference["version"],
            "dry_gap_hours": self.reference["dry_gap_hours"], "weather_snapshot_id": snapshot,
            "cn_snapshot_id": str(self.reference["cn_snapshot"]), "graph_version": self.graph_version,
            "upstream_status": "OK" if self.graph_version else "UNAVAILABLE",
            "available_at": observation["available_at"], "detected_at": observation.get("detected_at"),
            "evidence_available_at": max(
                [observation["available_at"], *(row["available_at"] for row in evidence),
                 *(item[2] for item in silver_evidence)], key=datetime.fromisoformat,
            ),
            "source_event_id": observation["event_id"], "stream_inputs": evidence, "silver_inputs": silver_evidence,
            "basins": assess_scope(self.reference, target, rain, cn, self.links),
        }
        if self.reference.get("reference_set_id"):
            result.update(
                reference_set_id=self.reference["reference_set_id"],
                reference_snapshot_id=str(self.reference["reference_snapshot_id"]),
            )
        result["revision"] = sha256(json.dumps(result, sort_keys=True, allow_nan=False).encode()).hexdigest()
        result["as_of_time"] = now.isoformat()
        result["published_at"] = datetime.now(UTC).isoformat()
        return publish_trial(redis, result, target, target + _FRESHNESS)
