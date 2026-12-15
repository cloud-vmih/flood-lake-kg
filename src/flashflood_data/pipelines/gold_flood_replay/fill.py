"""Fill replay gaps through the audited Assessment and Impact runtimes."""

import json
from datetime import datetime, timedelta

from flashflood_data.core.paths import ProjectPaths
from flashflood_data.pipelines.gold_basin_flood_assessment.models import (
    HOUR,
    WEATHER,
    AssessmentRequest,
)
from flashflood_data.pipelines.gold_flood_replay.models import ReplayRequest
from flashflood_data.pipelines.gold_flood_replay.runtime import build_runtime
from flashflood_data.pipelines.gold_impact.models import ImpactRequest, load_impact_config


def missing_ranges(targets, available):
    ranges = []
    for target in targets:
        if target in available:
            continue
        if ranges and ranges[-1][1] == target:
            ranges[-1] = (ranges[-1][0], target + HOUR)
        else:
            ranges.append((target, target + HOUR))
    return ranges


def prepare(request: ReplayRequest, *, cutoff: datetime) -> dict:
    runtime = build_runtime()
    replay = runtime.plan(request)
    result = {"request": request.model_dump(mode="json"), "replay": replay, "assessments": []}
    if not request.fill_missing:
        return result
    seed = runtime.seed(request, replay)
    recovered = runtime.compatible_releases(request, seed=seed, cutoff=cutoff)
    actual = sorted({*request.release_ids, *recovered.values()})
    request = request.model_copy(update={"release_ids": tuple(actual)})
    if recovered:
        result.update(request=request.model_dump(mode="json"), replay=runtime.plan(request))
    routing_policy = load_impact_config(ProjectPaths.discover().root).routing_policy_id
    result.update(
        graph_version=seed["exposure_context"]["graph_version"],
        routing_policy_id=routing_policy,
        impact_policy_id=seed["impact_policy_id"],
        impact_cutoff=cutoff.isoformat(),
    )
    if routing_policy != seed["exposure_context"]["routing_policy_id"]:
        result["existing_assessment_sets"] = [
            {"assessment_set_id": set_id, "target_time": slot["slot_time"], "window_hours": 3}
            for slot in result["replay"]["slots"]
            for set_id in json.loads(slot["assessment_set_refs"])
        ]
    ranges = missing_ranges(request.targets, {*seed["targets"], *recovered})
    if not ranges:
        return result

    from flashflood_data.pipelines.gold_basin_flood_assessment.runtime import (
        build_runtime as build_assessment,
    )

    config, _, cn_version = seed["assessment_context"]
    if not cn_version:
        raise ValueError("Automatic Replay requires a unique CN build in the seed release")
    assessment = build_assessment()
    weather_snapshot = None
    for start, end in ranges:
        plan = assessment.plan(AssessmentRequest(
            start=start, end=end, as_of_time=cutoff,
            warmup_start=max(request.warmup_start, start - timedelta(hours=168)),
            basin_version=seed["exposure_context"]["basin_version"],
            cn_build_version=cn_version,
            reference_set_id=seed["reference_set_id"],
            weather_snapshot_id=weather_snapshot,
        ), replay_weather=True)
        if (
            not plan["is_full_scope"]
            or plan["scope_id"] != seed["exposure_context"]["scope_id"]
            or plan["configuration_id"] != config
            or plan.get("classification_threshold_ref") != seed["threshold_ref"]
        ):
            raise ValueError("Current Assessment configuration differs from the replay seed")
        result["assessments"].append(plan)
        weather_snapshot = plan["pins"][WEATHER]
    result["weather_snapshot_id"] = weather_snapshot
    return result


def compute_impacts(plan, sets, *, cutoff):
    if not sets:
        return []
    from flashflood_data.pipelines.gold_impact.runtime import impact_runtime
    from flashflood_data.pipelines.gold_impact.worker import run_remote

    impact_plans = []
    with impact_runtime() as runtime:
        if (runtime.config.routing_policy_id != plan["routing_policy_id"]
                or runtime.publisher.policy.policy_id != plan["impact_policy_id"]):
            raise ValueError("Current Impact policy differs from the replay seed")
        for row in sets:
            if row["window_hours"] != 3:
                continue
            impact_plans.append(runtime.plan(ImpactRequest(
                assessment_set_id=row["assessment_set_id"], target_time=row["target_time"],
                graph_version=plan["graph_version"], as_of_time=cutoff,
            ), skip_published=False))
    return [run_remote("compute", {"plan": ref}) for ref in impact_plans]


def finalize(plan, releases):
    if not plan["assessments"] and not releases:
        return plan["replay"]
    request = ReplayRequest.model_validate(plan["request"])
    by_target = {
        datetime.fromisoformat(slot["slot_time"]): ref["release_id"]
        for slot in plan["replay"]["slots"] for ref in json.loads(slot["release_refs"])
    }
    updated = {
        datetime.fromisoformat(target): row["release_id"]
        for row in releases for target in row["target_times"]
    }
    by_target.update(updated)
    attempted = {
        target for item in plan["assessments"]
        for target in AssessmentRequest.model_validate(item["request"]).targets
    }
    final_request = request.model_copy(update={
        "release_ids": tuple(sorted(by_target.values())),
    })
    return build_runtime().plan(
        final_request, assessed_gaps=attempted - updated.keys(), weather_snapshot_id=plan.get("weather_snapshot_id"),
    )
