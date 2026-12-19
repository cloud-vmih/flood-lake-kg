"""Manual publication of a selected simulation frame, without a Live asset event."""

import json
import os
from datetime import datetime
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory

from flashflood_data.core.paths import ProjectPaths
from flashflood_data.live.simulation import (
    LABEL,
    TTL,
    gold_frame,
    read_session,
    recompute_gold_frame,
    sim_key,
)
from flashflood_data.live.simulation_dispatch import gold_enabled
from flashflood_data.live.threshold_policy import read_reference
from flashflood_data.pipelines.gold_basin_flood_assessment.models import (
    CURVE_NUMBER,
    HOUR,
    OUTPUT,
    SIMULATION_POLICY,
    WEATHER,
    SimulationAssessmentRequest,
    SimulationFrameRequest,
    canonical,
    digest,
)
from flashflood_data.pipelines.gold_basin_flood_assessment.publish import AssessmentPublisher
from flashflood_data.shared.metadata.registry import load_dataset_registry
from flashflood_data.storage.object_store import ObjectPublisher


def manual_frame(run_type, conf, *, request_type=SimulationFrameRequest):
    if not conf or not {"run_mode", "simulation_id", "sequence", "revision"}.intersection(conf):
        return None
    if run_type != "manual" or not gold_enabled():
        raise ValueError("Gold simulation requires an enabled manual run")
    return request_type.model_validate(conf)


def simulation_redis():
    from redis import Redis

    return Redis.from_url(
        os.environ["LIVE_SIMULATION_REDIS_URL"], socket_timeout=5, decode_responses=True,
    )


def selected_frame(redis, request):
    sid = request.simulation_id
    item = json.loads(redis.hget(sim_key(sid, "impacts"), str(request.sequence)) or "{}")
    if (item.get("revision") != request.revision
            or item.get("status") not in {"queued", "assessing", "computing", "published"}):
        raise ValueError("Simulation frame was not selected for publication")
    session = read_session(redis, sid)
    frame = gold_frame(redis, sid, request.sequence, request.revision)
    _check_session(frame, session)
    return frame


def _check_session(frame, session):
    if any(frame.get(key) != value for key, value in session.items()
           if key not in {"observations", "source_inputs"}):
        raise ValueError("Simulation frame and session disagree")


def _store_frame(store, frame):
    """Trust only the downloaded bytes at a server-generated content address."""
    body = canonical(frame).encode()
    checksum = sha256(body).hexdigest()
    key = f"artifacts/gold/simulation/{frame['simulation_id']}/{checksum}.json"
    publisher = ObjectPublisher(store, "warehouse")
    with TemporaryDirectory() as directory:
        path = Path(directory) / "frame.json"
        path.write_bytes(body)
        publisher.publish_file(path, final_key=key, run_id=frame["simulation_id"], media_type="application/json")
    saved = publisher.read_existing(key)
    if sha256(saved).hexdigest() != checksum:
        raise ValueError("Simulation artifact checksum mismatch")
    return json.loads(saved)


def plan_simulation(frame, session=None):
    if session is not None:
        _check_session(frame, session)
    request = SimulationAssessmentRequest.model_validate({
        key: frame[key] for key in SimulationAssessmentRequest.model_fields
    })
    reference = read_reference(ProjectPaths.discover().root)
    expected = set(reference["thresholds"])
    spec = frame["spec"]
    thresholds = frame["thresholds"]
    if (len(expected) != 179 or set(frame["basins"]) != expected
            or any(frame[key] != reference[key] for key in (
                "scope_id", "basin_version", "cn_snapshot", "cn_build_version",
            ))
            or thresholds["status"] != "assumed" or frame["label"] != LABEL
            or not 1 <= request.sequence <= spec["hours"]
            or request.target_time != datetime.fromisoformat(spec["start"]) + (request.sequence - 1) * HOUR):
        raise ValueError("Simulation frame differs from the approved session scope or time")
    basins = recompute_gold_frame(frame)
    if basins != frame["basins"]:
        raise ValueError("Live calculation does not reproduce the simulation frame")
    pins = {CURVE_NUMBER: frame["cn_snapshot"]}
    if frame["source"] == "pdir_copy":
        pins[WEATHER] = int(frame["weather_snapshot_id"])
    checksum = digest(frame)
    config_hash = digest([SIMULATION_POLICY, thresholds, frame["cn_build_version"]])
    metadata = {
        "simulation_id": request.simulation_id, "sequence": request.sequence,
        "revision": request.revision, "graph_version": request.graph_version,
        "policy_id": SIMULATION_POLICY, "reference_status": "assumed",
        "threshold_version": thresholds["version"], "label": LABEL,
        "artifact_uri": f"s3://warehouse/artifacts/gold/simulation/{request.simulation_id}/{checksum}.json",
        "artifact_sha256": checksum, "source": frame["source"], "as_of_time": request.as_of_time.isoformat(),
    }
    plan = {
        "request": request.model_dump(mode="json"),
        "basin_ids": sorted(basins), "basin_version": frame["basin_version"],
        "cn_build_version": frame["cn_build_version"], "pins": pins,
        "config_hash": config_hash, "configuration_id": "config-" + config_hash,
        "config": {"window_hours": [3], "algorithm_version": SIMULATION_POLICY},
        "is_full_scope": True, "simulation": metadata,
    }
    rows = []
    for basin_id, result in sorted(basins.items()):
        rain = result["rainfall"]["3"]
        excess = result["excess"]
        policy = result["rainfall_excess_policy"]
        status = policy["policy_data_status"]
        rows.append({
            "simulation_id": request.simulation_id, "basin_id": basin_id,
            "basin_version": frame["basin_version"], "target_time": request.target_time,
            "window_hours": 3, "cn_base": result["cn_ii"],
            "observation_cutoff": request.target_time if rain["value_mm"] is not None else None,
            "rainfall_mm": rain["value_mm"], "excess_rainfall_mm": excess["value_mm"],
            "rain_reference_mm": rain["threshold_mm"], "runoff_mm": None,
            "rain_ratio": rain["value_mm"] / rain["threshold_mm"] if rain["exceeds"] is not None else None,
            "excess_ratio": excess["value_mm"] / excess["threshold_mm"] if excess["exceeds"] is not None else None,
            "priority_level": policy["priority_level"], "data_status": status,
            "threshold_version": None, "calibration_status": "experimental",
            "quality_status": "passed" if status == "OK" else "warning",
            "reason_codes": result["reasons"], "coverage_by_signal": {},
            "source_refs": {
                "classification": {**metadata, "input_data_status": status,
                                   "rainfall": result["rainfall"], "excess": excess},
                "upstream": result["upstream"],
            },
        })
    return plan, rows


def publish_simulation(runtime, redis, request, run_id):
    frame = _store_frame(runtime.store, selected_frame(redis, request))
    plan, rows = plan_simulation(frame)
    registry = [row for row in load_dataset_registry(
        runtime.root / "config/shared/metadata.yaml", catalog_name=runtime.catalog.name,
    ) if row["dataset_id"] == f"{runtime.catalog.name}.{OUTPUT}"]
    result = AssessmentPublisher(runtime.catalog, runtime.policy).publish(
        plan, rows, orchestrator_run_id=run_id, registry_rows=registry,
    )
    item, = result["sets"]
    receipt = {key: item[key] for key in ("assessment_set_id", "graph_version", "target_time", "as_of_time")}
    redis.set(request.receipt_key("assessment"), canonical(receipt), ex=TTL)
    return receipt
