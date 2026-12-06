"""Build identities for terrain and travel outputs."""

from dataclasses import asdict

from flashflood_data.pipelines.silver_road.pipeline import digest
from flashflood_data.shared.spark.models import BuildSignature

EDGE = "silver.dim_road_edge"
OSM = "bronze.osm_feature_raw"
RASTER = "bronze.raster_coverage"
SOURCE = "meta.source_objects"
TERRAIN = "silver.road_edge_terrain"
TRAVEL = "silver.road_edge_travel_profile"
QUARANTINE = "quarantine.rejected_rows"
TERRAIN_JOB = "silver_road_edge_terrain"
PROFILE_JOB = "silver_road_routing_profile"
SUCCESS = {"succeeded", "succeeded_with_warning"}
CHECKPOINT_NAMESPACE = "silver-road-routing-profile"


def routing_versions(snapshots, road_version, config, *, selected_tiles=None):
    # Physical source metadata snapshots are audit pins. Immutable selected
    # objects determine the data revision when the catalog also holds other sources.
    raster_identity = (
        [asdict(pin) for pin in sorted(snapshots) if pin.table == RASTER]
        if selected_tiles is None
        else selected_tiles
    )
    terrain_config = config.terrain.model_dump(mode="json", exclude={"partitions"})
    terrain = BuildSignature.create(
        snapshots=tuple(pin for pin in snapshots if pin.table == EDGE),
        config_hash=digest((road_version, terrain_config, raster_identity)),
        policy_id=config.quality_policy_id,
        algorithm_version=config.terrain.algorithm_version,
        contract_version=config.contract_version,
    ).value
    travel = BuildSignature.create(
        snapshots=tuple(pin for pin in snapshots if pin.table in (EDGE, OSM)),
        config_hash=digest((terrain, config.model_dump(mode="json")["vehicle_profiles"])),
        policy_id=config.quality_policy_id,
        algorithm_version=config.travel_algorithm_version,
        contract_version=config.contract_version,
    ).value
    return f"terrain-{terrain}", f"routing-{travel}"


def stage_request(plan, stage, *, terrain_snapshot_id=None, dataset=None):
    from flashflood_data.pipelines.silver_road.pipeline import canonical
    from flashflood_data.shared.spark.models import PinnedSnapshot, SparkApplicationRequest

    by_stage = {"terrain": (False, False), "travel": (True, False), "publish": (True, True)}
    if stage not in by_stage or by_stage[stage] != (
        terrain_snapshot_id is not None,
        dataset is not None,
    ):
        raise ValueError("invalid routing profile stage or dependencies")
    terrain_stage = stage == "terrain"
    version = plan["terrain_version"] if terrain_stage else plan["routing_profile_version"]
    job_name = TERRAIN_JOB if terrain_stage else PROFILE_JOB
    pins = [PinnedSnapshot(**item) for item in plan["snapshots"]]
    if terrain_stage:
        pins = [pin for pin in pins if pin.table != OSM]
    else:
        pins.append(PinnedSnapshot(TERRAIN, terrain_snapshot_id))
    document = {
        "stage": stage,
        "plan": plan,
        "terrain_snapshot_id": terrain_snapshot_id,
        "dataset": dataset,
    }
    app_id = f"road-profile-{stage}-{digest(document)[:24]}"
    return SparkApplicationRequest(
        application_id=app_id,
        pipeline_run_id=version,
        pipeline=job_name,
        entrypoint="flashflood_data.pipelines.silver_road_routing_profile.spark_job",
        snapshots=tuple(sorted(pins)),
        build_signature=version,
        output_manifest_uri=f"s3://staging/silver/{PROFILE_JOB}/{app_id}/result.json",
        arguments=(canonical(document),),
    )
