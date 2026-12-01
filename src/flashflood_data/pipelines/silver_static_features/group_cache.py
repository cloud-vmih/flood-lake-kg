"""Source-dependent metric reuse using shared immutable staging manifests.

Cached metrics are computation results, not DQ approval. Every assembled build
must still pass Spark DQ and publish/audit. Table snapshot changes alone do not
invalidate an unchanged basin/source group.
"""

import json
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory

from flashflood_data.shared.spark.models import StagedDataset
from flashflood_data.shared.spark.staging import SparkStaging, StagingConflict, StagingManifest

CACHE_PIPELINE = "silver_static_group_cache"
CACHE_GROUPS = ("terrain", "soil", "landcover", "atlas")
SCHEMA_HASH = sha256(b"static-group-metrics-json-v1").hexdigest()


def canonical_bytes(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def dependency_identity(document, basin, group, config):
    """Fingerprint exact geometry, relevant inputs and computation configuration."""
    if group not in CACHE_GROUPS:
        raise ValueError("unsupported static cache group")
    selected = ([{"object_id": oid} for oid in basin["dem_object_ids"]] if group == "terrain" else
                [item for item in basin.get("extra_inputs", []) if item["group"] == group])
    inputs = []
    for item in selected:
        source = document["objects"][item["object_id"]]
        inputs.append({**item, **{key: source[key] for key in ("object_id", "checksum", "size_bytes", "object_uri")}})
    inputs.sort(key=lambda item: canonical_bytes(item))
    parameters = {}
    if group == "terrain":
        parameters = {"crs": config.processing_crs, "resolution_m": config.terrain_resolution_m,
                      "context_buffer_m": config.hydrology_context_buffer_m if "hydrology" in config.feature_groups else None}
    elif group == "soil":
        parameters = {"depth_bands_cm": config.model_dump(mode="json")["soil_depth_bands_cm"]}
    elif group == "atlas":
        parameters = {"fields": basin["atlas"]["fields"]}
    return {
        "cache_version": "v1", "group": group,
        "basin_id": basin["basin_id"], "basin_version": basin["basin_version"],
        "geometry_hash": sha256(bytes.fromhex(basin["geometry_hex"])).hexdigest(),
        "algorithm_version": config.transform_version, "contract_version": config.contract_version,
        "inputs": inputs, "parameters": parameters,
    }


def dependency_signature(identity):
    return sha256(canonical_bytes(identity)).hexdigest()


@dataclass(frozen=True)
class CachedGroup:
    identity: dict
    metrics: dict
    manifest: StagingManifest
    size_bytes: int

    @property
    def object_id(self):
        return sha256(f"{self.manifest.build_signature}:{self.manifest.datasets[0].checksum}".encode()).hexdigest()

    @property
    def dataset(self):
        return self.manifest.datasets[0]


class StaticGroupCache:
    """Persist reusable derived JSON, retaining its original pinned snapshot evidence."""

    def __init__(self, store):
        self.store = store
        self.staging = SparkStaging(store, bucket="derived")

    @staticmethod
    def _prefix(identity):
        signature = dependency_signature(identity)
        return f"derived/silver/{CACHE_PIPELINE}/{signature}/{identity['group']}"

    def load(self, identity):
        signature = dependency_signature(identity)
        manifest = self.staging.load_completed(CACHE_PIPELINE, signature, identity["group"])
        if manifest is None:
            return None
        expected_uri = f"s3://{self._prefix(identity)}/metrics.json"
        if (manifest.pipeline != CACHE_PIPELINE or manifest.pipeline_run_id != signature
            or manifest.batch_id != identity["group"] or manifest.build_signature != signature
            or len(manifest.datasets) != 1 or manifest.datasets[0].uri != expected_uri
            or manifest.datasets[0].schema_hash != SCHEMA_HASH or manifest.datasets[0].row_count != 1):
            raise StagingConflict("static group cache manifest identity mismatch")
        key = expected_uri.removeprefix("s3://")
        if not self.store.exists(key):
            raise StagingConflict("completed static group cache has missing payload")
        payload = self.store.read(key)
        if sha256(payload).hexdigest() != manifest.datasets[0].checksum:
            raise StagingConflict("static group cache checksum mismatch")
        data = json.loads(payload)
        if data.get("identity") != identity or not isinstance(data.get("metrics"), dict):
            raise StagingConflict("static group cache payload identity mismatch")
        # Reject non-standard NaN/Infinity JSON even if both manifest and payload agree.
        canonical_bytes(data)
        return CachedGroup(identity, data["metrics"], manifest, len(payload))

    def save(self, identity, metrics, snapshots):
        payload = canonical_bytes({"identity": identity, "metrics": metrics})
        prefix = self._prefix(identity)
        key = f"{prefix}/metrics.json"
        checksum = sha256(payload).hexdigest()
        if self.store.exists(key):
            if self.store.sha256(key) != checksum:
                raise StagingConflict("same static group dependencies produced different metrics")
        else:
            with TemporaryDirectory(prefix="static-group-cache-") as temp:
                file = Path(temp) / "metrics.json"
                file.write_bytes(payload)
                self.store.upload(file, key, {"content-type": "application/json"})
        signature = dependency_signature(identity)
        manifest = StagingManifest(
            pipeline=CACHE_PIPELINE, pipeline_run_id=signature, batch_id=identity["group"],
            build_signature=signature, input_snapshots=tuple(snapshots),
            datasets=(StagedDataset(uri=f"s3://{key}", schema_hash=SCHEMA_HASH, row_count=1, checksum=checksum),),
        )
        manifest_key = f"{prefix}/manifest.json"
        if self.store.exists(manifest_key):
            existing = StagingManifest.from_json(self.store.read(manifest_key).decode())
            # Preserve initial snapshot evidence across broad table-snapshot changes.
            if (existing.pipeline != manifest.pipeline or existing.pipeline_run_id != signature
                or existing.batch_id != manifest.batch_id or existing.build_signature != signature
                or existing.datasets != manifest.datasets):
                raise StagingConflict("static group cache conflicts with original manifest")
            manifest = existing
        self.staging.commit(manifest)
        return CachedGroup(identity, metrics, manifest, len(payload))
