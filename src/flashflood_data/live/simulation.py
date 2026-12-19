"""Isolated simulation scenarios and immutable inputs for the Live calculation."""

import json
import os
import re
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from math import isfinite
from pathlib import Path
from typing import Annotated, Literal
from uuid import UUID, uuid4

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    StrictBool,
    StrictInt,
    model_validator,
)

from flashflood_data.live.threshold_policy import read_reference
from flashflood_data.shared.basin_scope import assessment_scope_id

LABEL = "MÔ PHỎNG · NGƯỠNG GIẢ ĐỊNH"
TTL = 86400
PREFIX = "floodlake:sim:v1:"
HOUR = timedelta(hours=1)
Rain = Annotated[float, Field(strict=True, ge=0, allow_inf_nan=False)]
_IDENTITIES = ("scope_id", "basin_version", "cn_build_version", "cn_snapshot")


class SimulationSpec(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    request_id: UUID
    start: AwareDatetime
    source: Literal["synthetic", "pdir_copy"]
    hours: StrictInt = Field(ge=1, le=24)
    seconds_per_hour: StrictInt = Field(ge=1, le=600)
    dry_background: StrictBool
    rainfall_mm: dict[str, list[Rain]] = Field(default_factory=dict, max_length=179)
    impact_steps: list[StrictInt] = Field(default_factory=list, max_length=24)

    @model_validator(mode="after")
    def check_scenario(self):
        if self.start.utcoffset() or self.start.minute or self.start.second or self.start.microsecond:
            raise ValueError("start must be the end of a whole hour in UTC")
        try:
            self.start - 48 * HOUR
            self.start + self.hours * HOUR
        except OverflowError as error:
            raise ValueError("scenario outside datetime range") from error
        if len(set(self.impact_steps)) != len(self.impact_steps) or any(
            not 1 <= step <= self.hours for step in self.impact_steps
        ):
            raise ValueError("impact steps must be distinct and within the simulation")
        if self.source == "synthetic":
            if not self.dry_background or not self.rainfall_mm:
                raise ValueError("synthetic scenarios require rain series and a confirmed dry background")
            if any(len(row) != self.hours for row in self.rainfall_mm.values()):
                raise ValueError("each series must include every hour")
        elif self.dry_background or self.rainfall_mm:
            raise ValueError("PDIR observations cannot be overridden or filled")
        return self


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def digest(value):
    return sha256(encode(value).encode()).hexdigest()


def sim_key(simulation_id, suffix):
    if not re.fullmatch(r"sim-[a-zA-Z0-9-]{1,64}", simulation_id):
        raise ValueError("invalid simulation id")
    return f"{PREFIX}{{{simulation_id}}}:{suffix}"


def _root():
    return Path(os.environ.get("FLASHFLOOD_PROJECT_ROOT", "."))


def _thresholds():
    path = _root() / "config/pipelines/gold/live_demo_thresholds.json"
    demo = json.loads(path.read_text(encoding="utf-8"))
    for key in ("rain_1h_mm", "rain_3h_mm", "rain_6h_mm", "excess_3h_mm", "initial_abstraction_ratio"):
        if type(demo[key]) not in (float, int) or not isfinite(demo[key]) or demo[key] <= 0:
            raise ValueError("invalid assumed threshold")
    if (not demo["version"] or demo["status"] != "assumed" or demo["initial_abstraction_ratio"] > 1
            or type(demo["dry_gap_hours"]) is not int or not 1 <= demo["dry_gap_hours"] < 48
            or type(demo["warmup_hours"]) is not int or demo["warmup_hours"] != 48):
        raise ValueError("invalid simulation policy")
    return demo


def prepare_session(spec: SimulationSpec, pins: dict) -> dict:
    approved = read_reference(_root())
    basins = sorted(approved["thresholds"])
    if (len(basins) != 179 or assessment_scope_id(approved["basin_version"], basins) != approved["scope_id"]
            or any(pins[key] != approved[key] for key in _IDENTITIES)):
        raise ValueError("incompatible basin or curve number version")
    if not spec.rainfall_mm.keys() <= set(basins):
        raise ValueError("rainfall outside approved scope")
    for basin, row in pins["curve_numbers"].items():
        if (basin not in basins or str(row["basin_id"]) != basin
                or row["cn_build_version"] != approved["cn_build_version"]
                or not 0 < row["cn_ii"] <= 100 or row["quality_status"] not in ("passed", "warning")
                or not approved["minimum_cn_coverage"] <= row["coverage_fraction"] <= 1):
            raise ValueError("incompatible CN II")
    if (pins["links"] and not pins["graph_version"]) or any(
        basin not in basins or not set(links) <= set(basins) for basin, links in pins["links"].items()
    ):
        raise ValueError("graph outside approved scope")
    session = {
        **pins, "thresholds": _thresholds(), "basin_ids": basins, "spec": spec.model_dump(mode="json"),
        "simulation_id": f"sim-{uuid4().hex}", "source": spec.source, "run_mode": "simulation",
        "as_of_time": datetime.now(UTC).isoformat(), "label": LABEL,
    }
    return json.loads(encode(session))


def load_pins(spec: SimulationSpec) -> dict:
    """Read the approved CN snapshot, READY graph and optional audited PDIR copy once."""
    from contextlib import ExitStack

    import httpx

    from flashflood_data.live.threshold_worker import TrialWorker
    from flashflood_data.serving.trino import TrinoReader

    approved = read_reference(_root())
    with ExitStack() as stack:
        client = stack.enter_context(httpx.Client(
            base_url=os.getenv("LIVE_TRINO_URL", "http://trino:8080"),
            headers={"X-Trino-User": "floodlakekg"},
        ))
        graph = None
        uri, password = os.getenv("NEO4J_URI"), os.getenv("NEO4J_PASSWORD")
        if uri and password:
            from neo4j import GraphDatabase

            graph = stack.enter_context(GraphDatabase.driver(
                uri, auth=("neo4j", password), connection_timeout=3,
                connection_acquisition_timeout=4, max_transaction_retry_time=0,
            ))
        worker = TrialWorker(approved, TrinoReader(client), graph)
        numbers = worker._curve_numbers()
        worker._graph()
        pins = {
            **{key: approved[key] for key in _IDENTITIES},
            "curve_numbers": numbers, "graph_version": worker.graph_version, "links": worker.links,
            "weather_snapshot_id": None, "source_inputs": [],
        }
        if spec.source == "pdir_copy":
            hours = [spec.start + i * HOUR for i in range(-48, spec.hours)]
            snapshot, rows = worker._silver_rain(hours, datetime.now(UTC))
            if not snapshot:
                raise ValueError("no audited PDIR snapshot")
            observations = {hour.isoformat(): {} for hour in hours}
            refs = set()
            for row in rows:
                end = datetime.fromisoformat(row["window_end"]).astimezone(UTC).isoformat()
                value, coverage = row["value"], row["coverage"]
                if (value is not None and isfinite(value) and value >= 0 and coverage is not None
                        and approved["minimum_weather_coverage"] <= coverage <= 1):
                    observations[end][str(row["basin_id"])] = value
                refs.add((end, row["available_at"], row["source_slice_id"]))
            pins.update(
                weather_snapshot_id=str(snapshot), observations=observations,
                source_profile=approved["profiles"]["rain_1h_mm"],
                source_inputs=[{"window_end": end, "available_at": received, "source_slice_id": source}
                               for end, received, source in sorted(refs)],
            )
        return pins


def _read(redis, key):
    value = redis.get(key)
    if value is None:
        raise KeyError(key)
    return json.loads(value)


def read_session(redis, simulation_id):
    return _read(redis, sim_key(simulation_id, "session"))


def touch_session(redis, simulation_id):
    """Extend activity in real time, independently of the simulated clock."""
    with redis.pipeline(transaction=False) as pipe:
        for key in redis.scan_iter(match=sim_key(simulation_id, "*"), count=200):
            pipe.expire(key, TTL)
        pipe.execute()


def get_frame(redis, simulation_id: str, sequence: int):
    from flashflood_data.live.simulation_preview import visible_preview

    frame = _read(redis, sim_key(simulation_id, f"frame:{int(sequence)}"))
    preview = visible_preview(redis, frame)
    if preview:
        frame["preview"] = preview
    return frame


def get_session(redis, simulation_id: str):
    session = read_session(redis, simulation_id)
    state = _read(redis, sim_key(simulation_id, "state"))
    sequence = state["sequence"]
    impacts = {key: json.loads(value) for key, value in redis.hgetall(
        sim_key(simulation_id, "impacts")
    ).items()}
    # A previous hour can become ready while the rain clock is already several hours ahead.
    # Expose only a readiness flag. The selected frame is revalidated on every detail request.
    waiting = [key for key, item in impacts.items() if item["status"] in {"queued", "assessing", "computing"}]
    if waiting:
        start = datetime.fromisoformat(session["spec"]["start"])
        previews = redis.hmget(sim_key(simulation_id, "previews"), waiting)
        for key, raw in zip(waiting, previews, strict=True):
            if not raw:
                continue
            preview = json.loads(raw)
            expected_time = start + (int(key) - 1) * HOUR
            if (
                preview.get("status") == "PROVISIONAL"
                and preview.get("simulation_id") == simulation_id
                and preview.get("sequence") == int(key)
                and preview.get("target_time") == expected_time.isoformat()
                and preview.get("graph_version") == session["graph_version"]
                and preview.get("revision") == impacts[key]["revision"]
            ):
                impacts[key]["preview_ready"] = True
    return {
        **{key: session[key] for key in ("simulation_id", "source", "thresholds", "basin_version",
                                         "run_mode", "label", "graph_version")},
        **{key: session["spec"][key] for key in ("start", "hours", "impact_steps", "seconds_per_hour")},
        "sequence": sequence, "status": state["status"], "error": state.get("error"),
        "cn_ii": {basin: session["curve_numbers"].get(basin, {}).get("cn_ii")
                  for basin in session["basin_ids"]},
        "frame": get_frame(redis, simulation_id, sequence) if sequence else None,
        "impacts": impacts,
    }


def create_session(redis, spec: SimulationSpec):
    request_key = PREFIX + "create:" + str(spec.request_id)
    known = redis.get(request_key)
    if known is None:
        session = prepare_session(spec, load_pins(spec))
        sid = session["simulation_id"]

        def create(pipe):
            existing = pipe.get(request_key)
            pipe.multi()
            if existing:
                return existing
            pipe.set(request_key, sid, ex=TTL)
            pipe.set(sim_key(sid, "session"), encode(session), ex=TTL)
            pipe.set(sim_key(sid, "state"), encode({"status": "ready", "sequence": 0}), ex=TTL)
            return sid

        known = redis.transaction(create, request_key, value_from_callable=True)
    if read_session(redis, known)["spec"] != spec.model_dump(mode="json"):
        raise ValueError("request ID already used by a different scenario")
    return get_session(redis, known)


_TRANSITIONS = {
    "start": ({"ready"}, "running"),
    "resume": ({"paused"}, "running"),
    "pause": ({"running"}, "paused"),
    "step": ({"ready", "paused"}, "paused"),
    "stop": ({"ready", "running", "paused"}, "stopped"),
}


def command_session(redis, simulation_id: str, command: str, sequence: int | None, request_id: str):
    """Record a state transition and its scheduler command atomically."""
    if command not in _TRANSITIONS or sequence is not None:
        raise ValueError("invalid simulation command")
    state_key = sim_key(simulation_id, "state")
    stream = sim_key(simulation_id, "commands")
    request = sim_key(simulation_id, f"command:{UUID(str(request_id))}")

    def transition(pipe):
        state = _read(pipe, state_key)
        prior = pipe.get(request)
        if prior:
            if prior != command:
                raise ValueError("request ID already used for another command")
            pipe.multi()
            return
        allowed, status = _TRANSITIONS[command]
        if state["status"] not in allowed or (state.get("step_pending") and command != "stop"):
            raise ValueError("command unavailable in this state")
        state.update(status=status, step_pending=command == "step", next_at=0)
        pipe.multi()
        pipe.set(request, command, ex=TTL)
        pipe.set(state_key, encode(state), ex=TTL)
        pipe.xadd(stream, {"command": command, "request_id": str(request_id)}, maxlen=128)
        pipe.expire(stream, TTL)

    redis.transaction(transition, state_key, request)
    touch_session(redis, simulation_id)
    return get_session(redis, simulation_id)


def recompute_gold_frame(frame: dict) -> dict:
    """Run Live's shared SCS–CN and graph logic entirely from the frozen revision."""
    from flashflood_data.live.threshold_worker import assess_scope

    basins = frame["basin_ids"]
    if (len(basins) != 179 or len(set(basins)) != len(basins)
            or assessment_scope_id(frame["basin_version"], basins) != frame["scope_id"]):
        raise ValueError("simulation scope mismatch")
    thresholds = frame["thresholds"]
    reference = {**thresholds, "basin_version": frame["basin_version"],
                 "thresholds": dict.fromkeys(basins, thresholds)}
    rain = {basin: {} for basin in basins}
    source = "pdir_now" if frame["source"] == "pdir_copy" else "synthetic"
    for timestamp, values in frame["rainfall_mm"].items():
        end = datetime.fromisoformat(timestamp)
        for basin, mm in values.items():
            if mm is not None:
                rain[basin][end] = {"value": mm, "source_id": source, "window_end": timestamp}
    result = assess_scope(reference, datetime.fromisoformat(frame["target_time"]),
                          rain, frame["curve_numbers"], frame["links"])
    if set(result) != set(basins):
        raise ValueError("assessment scope mismatch")
    for basin, row in result.items():
        row["cn_ii"] = frame["curve_numbers"].get(basin, {}).get("cn_ii")
        reasons = []
        if row["cn_ii"] is None:
            reasons.append("MISSING_CN_II")
        if any(signal["value_mm"] is None for signal in row["rainfall"].values()):
            reasons.append("MISSING_RAIN_OR_COVERAGE")
        if row["cn_ii"] is not None and row["excess"]["value_mm"] is None:
            reasons.append("INSUFFICIENT_HISTORY")
        if not frame["graph_version"]:
            reasons.append("GRAPH_UNAVAILABLE")
        row["reasons"] = reasons
    return result


def gold_frame(redis, simulation_id: str, sequence: int, revision: str) -> dict:
    """Read only the requested immutable revision. Never follow a latest pointer."""
    from base64 import b64decode
    from zlib import decompress

    if not re.fullmatch("[0-9a-f]{64}", revision):
        raise ValueError("invalid frame revision")
    key = sim_key(simulation_id, f"gold:{int(sequence)}:{revision}")
    payload = redis.get(key)
    if payload is None:
        raise KeyError(key)
    frame = json.loads(decompress(b64decode(payload)))
    checksum = frame.pop("checksum")
    if (frame["simulation_id"] != simulation_id or frame["sequence"] != sequence
            or frame["revision"] != revision or checksum != digest(frame)):
        raise ValueError("simulation frame failed integrity check")
    return {**frame, "checksum": checksum}
