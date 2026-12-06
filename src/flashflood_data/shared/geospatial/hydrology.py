"""Domain-scoped native hydrology and immutable, checksummed routing artifacts.

Raw physical elevations never include the artificial gradients used for routing.
The backend is imported only inside the resource-gated builder.
"""

from __future__ import annotations

import fcntl
import hashlib
import json
import math
import os
import tempfile
import time
from collections.abc import Mapping, Sequence
from contextlib import ExitStack
from dataclasses import asdict, dataclass, field
from importlib.metadata import version
from pathlib import Path
from typing import Any

import numpy as np
import rasterio
from rasterio.crs import CRS
from rasterio.enums import Resampling
from rasterio.transform import Affine, from_origin
from rasterio.vrt import WarpedVRT

D8_OFFSETS = {
    64: (-1, 0),
    128: (-1, 1),
    1: (0, 1),
    2: (1, 1),
    4: (1, 0),
    8: (1, -1),
    16: (0, -1),
    32: (-1, -1),
}
D8_MAP = tuple(D8_OFFSETS)


@dataclass(frozen=True)
class RoutingPolicy:
    metric_crs: str = "EPSG:32648"
    resolution_m: float = 30.0
    backend_version: str = "0.5"
    algorithm_version: str = "dem_d8_v1"
    max_cells: int = 10_000_000
    max_memory_bytes: int = 4_000_000_000
    memory_bytes_per_cell: int = 256
    memory_headroom: float = 1.5
    domain_complete: bool = False
    vertical_unit: str = "m"
    vertical_datum: str = "unknown"
    resampling: str = "bilinear"

    def __post_init__(self):
        crs = CRS.from_user_input(self.metric_crs)
        if not crs.is_projected or crs.linear_units != "metre":
            raise ValueError("routing CRS must use projected metres")
        for name in (
            "resolution_m",
            "max_cells",
            "max_memory_bytes",
            "memory_bytes_per_cell",
            "memory_headroom",
        ):
            value = getattr(self, name)
            if not math.isfinite(value) or value <= 0:
                raise ValueError(f"{name} must be finite and positive")
        if self.memory_headroom < 1 or self.vertical_unit != "m":
            raise ValueError("memory headroom >=1 and vertical_unit=m required")
        if not self.algorithm_version or not self.backend_version or not self.vertical_datum:
            raise ValueError("algorithm/backend version and vertical datum required")
        if self.resampling not in ("nearest", "bilinear", "cubic"):
            raise ValueError("unsupported DEM resampling")


@dataclass(frozen=True)
class RoutingGrid:
    original_dem: np.ndarray
    conditioned_dem: np.ndarray
    flow_direction: np.ndarray
    flow_accumulation: np.ndarray
    valid_mask: np.ndarray
    transform: Affine
    crs: str
    manifest: Mapping[str, Any] = field(default_factory=dict)
    conditioning_delta: np.ndarray | None = None


@dataclass(frozen=True)
class TraceResult:
    cells: tuple[tuple[int, int], ...]
    length_m: float
    reason_code: str
    boundary_touched: bool
    reached: bool


def trace_flow_path(grid, start_cell, end_cell, max_steps=100_000):
    """Follow deterministic D8; callers must guard even successful boundary paths."""
    if max_steps <= 0:
        raise ValueError("max_steps must be positive")
    rows, cols = grid.valid_mask.shape
    cell, target = tuple(start_cell), tuple(end_cell)
    cells, seen, length, boundary = [], set(), 0.0, False
    transform = (
        grid.transform if isinstance(grid.transform, Affine) else Affine(*grid.transform[:6])
    )
    reason = "max_steps"
    reached = False
    for _ in range(max_steps + 1):
        row, col = cell
        if not (0 <= row < rows and 0 <= col < cols):
            reason, boundary = "boundary_hit", True
            break
        if not grid.valid_mask[cell]:
            reason = "nodata"
            break
        if cell in seen:
            reason = "flow_cycle"
            break
        seen.add(cell)
        cells.append(cell)
        boundary |= row in (0, rows - 1) or col in (0, cols - 1)
        boundary |= not grid.valid_mask[
            max(0, row - 1) : min(rows, row + 2), max(0, col - 1) : min(cols, col + 2)
        ].all()
        if cell == target:
            reason, reached = "reached", True
            break
        if len(cells) > max_steps:
            break
        offset = D8_OFFSETS.get(int(grid.flow_direction[cell]))
        if offset is None:
            reason = "no_flow"
            break
        dr, dc = offset
        length += math.hypot(
            transform.a * dc + transform.b * dr, transform.d * dc + transform.e * dr
        )
        cell = row + dr, col + dc
    return TraceResult(tuple(cells), length, reason, boundary, reached)


def _digest(path):
    h = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def _canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _condition(dem, valid, transform, crs, policy):
    # This native phase owns one worker slot, not all host CPUs. Initialize the
    # pool conservatively before lazy backend import, and mask any existing pool.
    os.environ.setdefault("NUMBA_NUM_THREADS", "1")
    os.environ.setdefault("OMP_NUM_THREADS", "1")
    os.environ.setdefault("NUMBA_CACHE_DIR", str(Path(tempfile.gettempdir()) / f"flashflood-numba-{os.getuid()}"))
    import numba

    numba.set_num_threads(1)
    if version("pysheds") != policy.backend_version:
        raise ValueError("installed pysheds version differs from pinned backend_version")
    from pysheds.grid import Grid
    from pysheds.sview import Raster, ViewFinder

    view = ViewFinder(affine=transform, shape=dem.shape, nodata=-9999.0, crs=crs)
    # Reprojection can give physically level pixels different float values.
    # Round only the routing input so PySheds treats those pixels as one flat.
    raster = Raster(np.where(valid, np.round(dem, decimals=3), -9999.0), viewfinder=view)
    backend = Grid(viewfinder=view)
    filled = backend.fill_depressions(backend.fill_pits(raster))
    conditioned = backend.resolve_flats(filled)
    direction = backend.flowdir(conditioned, dirmap=D8_MAP)
    accumulation = backend.accumulation(direction, dirmap=D8_MAP)
    return np.asarray(conditioned), np.asarray(direction), np.asarray(accumulation)


def _write_raster(path, values, transform, crs):
    values = np.asarray(values)
    if values.dtype == bool:
        values = values.astype("uint8")
    nodata = np.nan if values.dtype.kind == "f" else None
    with rasterio.open(
        path,
        "w",
        driver="GTiff",
        height=values.shape[0],
        width=values.shape[1],
        count=1,
        dtype=values.dtype,
        crs=crs,
        transform=transform,
        nodata=nodata,
        compress="deflate",
    ) as dst:
        dst.write(values, 1)
    with open(path, "rb") as handle:
        os.fsync(handle.fileno())


def build_routing_artifact(dem_sources: Sequence, domain, policy: RoutingPolicy, output_root):
    """Mosaic into one metric domain, condition once, publish manifest atomically.

    Domain bounds are in policy.metric_crs. A mapping may declare ``crs`` and
    ``upstream_complete``; completeness requires both that declaration and policy.
    No remote URI credentials are embedded or persisted. Sources are local files.
    """
    domain = dict(domain) if isinstance(domain, Mapping) else {"bounds": list(domain.bounds)}
    bounds = tuple(domain["bounds"])
    if (
        len(bounds) != 4
        or not all(math.isfinite(v) for v in bounds)
        or bounds[0] >= bounds[2]
        or bounds[1] >= bounds[3]
    ):
        raise ValueError("invalid domain bounds")
    if CRS.from_user_input(domain.get("crs", policy.metric_crs)) != CRS.from_user_input(
        policy.metric_crs
    ):
        raise ValueError("domain bounds CRS must equal metric CRS")
    width = math.ceil((bounds[2] - bounds[0]) / policy.resolution_m)
    height = math.ceil((bounds[3] - bounds[1]) / policy.resolution_m)
    count = width * height
    estimated = math.ceil(count * policy.memory_bytes_per_cell * policy.memory_headroom)
    if count > policy.max_cells or estimated > policy.max_memory_bytes:
        raise ValueError(
            f"native hydrology resource budget exceeded: {count} cells, {estimated} bytes"
        )
    if not dem_sources:
        raise ValueError("DEM sources required")
    inputs = []
    for source in dem_sources:
        item = dict(source) if isinstance(source, Mapping) else {"path": str(source)}
        path = Path(item.get("path", item.get("uri", ""))).resolve()
        checksum = _digest(path)
        expected = item.get("checksum", item.get("sha256"))
        if expected is not None and expected.removeprefix("sha256:") != checksum:
            raise ValueError("DEM source checksum mismatch")
        record = {
            "path": str(path),
            "sha256": checksum,
            "object_id": item.get("object_id", checksum),
        }
        if item.get("original_raw_checksum") is not None:
            raw_checksum = item["original_raw_checksum"]
            if (
                not isinstance(raw_checksum, str)
                or len(raw_checksum) != 64
                or any(c not in "0123456789abcdef" for c in raw_checksum)
            ):
                raise ValueError("original Raw checksum must be canonical SHA-256")
            record["original_raw_checksum"] = raw_checksum
        inputs.append(record)
    inputs.sort(key=lambda item: (item["object_id"], item["sha256"]))
    transform = from_origin(bounds[0], bounds[3], policy.resolution_m, policy.resolution_m)
    descriptor = {
        "inputs": [{key: value for key, value in item.items() if key != "path"} for item in inputs],
        "domain": domain,
        "policy": asdict(policy),
        "shape": [height, width],
        "transform": list(transform)[:6],
        "backend": "pysheds",
        "conditioning_version": "millimetre_rounding_v1",
        "format_version": 1,
    }
    signature = hashlib.sha256(_canonical(descriptor).encode()).hexdigest()
    root = Path(output_root).resolve()
    root.mkdir(parents=True, exist_ok=True)
    target = root / signature
    manifest_path = target / "manifest.json"
    with open(root / f".{signature}.lock", "a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if manifest_path.exists():
            return dict(
                load_routing_artifact(
                    manifest_path, expected_signature=signature, metadata_only=True
                )
            )
        started = time.monotonic()
        with tempfile.TemporaryDirectory(prefix=f".{signature}.", dir=root) as stage:
            stage = Path(stage)
            dem = np.full((height, width), np.nan)
            with ExitStack() as stack:
                for item in inputs:
                    source = stack.enter_context(rasterio.open(item["path"]))
                    if source.crs is None:
                        raise ValueError("DEM source CRS required")
                    scale, offset = float(source.scales[0]), float(source.offsets[0])
                    if not math.isfinite(scale) or not math.isfinite(offset) or scale == 0:
                        raise ValueError("DEM scale/offset must be finite and scale nonzero")
                    units = source.tags().get("vertical_unit", source.units[0] or "m")
                    if units not in ("m", "metre", "meter"):
                        raise ValueError("DEM source vertical unit mismatch")
                    datum = source.tags().get("vertical_datum")
                    if datum and datum != policy.vertical_datum:
                        raise ValueError("DEM source vertical datum mismatch")
                    vrt = stack.enter_context(
                        WarpedVRT(
                            source,
                            crs=policy.metric_crs,
                            transform=transform,
                            width=width,
                            height=height,
                            resampling=Resampling[policy.resampling],
                            nodata=np.nan,
                            dtype="float64",
                        )
                    )
                    # Linear unpacking commutes with the selected interpolation;
                    # apply only after masked read so nodata never becomes elevation.
                    values = vrt.read(1, masked=True).filled(np.nan) * scale + offset
                    valid = np.isfinite(values)
                    dem[valid & ~np.isfinite(dem)] = values[valid & ~np.isfinite(dem)]
            valid = np.isfinite(dem)
            if not valid.any():
                raise ValueError("DEM domain has no valid coverage")
            conditioned, direction, accumulation = _condition(
                dem, valid, transform, policy.metric_crs, policy
            )
            conditioned = np.where(valid, conditioned, np.nan)
            direction = np.where(valid, direction, 0).astype("int16")
            accumulation = np.where(valid, accumulation, np.nan)
            arrays = {
                "original_metric_dem": dem,
                "conditioned_dem": conditioned,
                "conditioning_delta": conditioned - dem,
                "flow_direction": direction,
                "flow_accumulation": accumulation,
                "valid_mask": valid,
            }
            files = {}
            for name, values in arrays.items():
                path = stage / f"{name}.tif"
                _write_raster(path, values, transform, policy.metric_crs)
                files[name] = {"path": path.name, "sha256": _digest(path)}
            # Ensure inputs stayed pinned throughout the native computation.
            if any(_digest(item["path"]) != item["sha256"] for item in inputs):
                raise ValueError("DEM source checksum changed during build")
            manifest = {
                **descriptor,
                "artifact_id": signature,
                "signature": signature,
                "status": "ready",
                "manifest_uri": str(manifest_path),
                "crs": policy.metric_crs,
                "files": files,
                "accumulation_scope": "complete_domain"
                if policy.domain_complete and domain.get("upstream_complete") and valid.all()
                else "local_to_domain",
                "coverage_fraction": float(valid.mean()),
                "estimated_memory_bytes": estimated,
                "build_seconds": time.monotonic() - started,
            }
            target.mkdir(exist_ok=True)
            for name in files:
                os.replace(stage / files[name]["path"], target / files[name]["path"])
            temporary_manifest = stage / "manifest.json"
            temporary_manifest.write_text(_canonical(manifest))
            with temporary_manifest.open("rb") as handle:
                os.fsync(handle.fileno())
            os.replace(temporary_manifest, manifest_path)
            directory_fd = os.open(target, os.O_RDONLY)
            try:
                os.fsync(directory_fd)
            finally:
                os.close(directory_fd)
            return manifest


def load_routing_artifact(manifest_uri, *, expected_signature=None, metadata_only=False):
    """Verify ready marker, signature, every checksum and raster grid before reuse."""
    if isinstance(manifest_uri, Mapping):
        manifest_uri = manifest_uri["manifest_uri"]
    path = Path(manifest_uri)
    manifest = json.loads(path.read_text())
    descriptor = {
        key: manifest[key]
        for key in ("inputs", "domain", "policy", "shape", "transform", "backend", "format_version")
    }
    if "conditioning_version" in manifest:
        descriptor["conditioning_version"] = manifest["conditioning_version"]
    signature = hashlib.sha256(_canonical(descriptor).encode()).hexdigest()
    if (
        manifest.get("status") != "ready"
        or signature != manifest.get("signature")
        or signature != manifest.get("artifact_id")
    ):
        raise ValueError("routing manifest signature/status mismatch")
    if expected_signature is not None and signature != expected_signature:
        raise ValueError("routing manifest requested signature mismatch")
    arrays = {}
    expected_names = {
        "original_metric_dem",
        "conditioned_dem",
        "conditioning_delta",
        "flow_direction",
        "flow_accumulation",
        "valid_mask",
    }
    if set(manifest["files"]) != expected_names:
        raise ValueError("routing manifest raster set mismatch")
    for name, entry in manifest["files"].items():
        raster_path = path.parent / entry["path"]
        if raster_path.parent.resolve() != path.parent.resolve():
            raise ValueError("routing artifact path escapes directory")
        if not raster_path.exists() or _digest(raster_path) != entry["sha256"]:
            raise ValueError(f"routing artifact checksum mismatch: {name}")
        with rasterio.open(raster_path) as dataset:
            if (
                list(dataset.shape) != manifest["shape"]
                or list(dataset.transform)[:6] != manifest["transform"]
                or dataset.crs != CRS.from_user_input(manifest["crs"])
            ):
                raise ValueError("routing artifact grid mismatch")
            if not metadata_only:
                values = dataset.read(1)
                if name == "valid_mask":
                    values = values.astype(bool)
                values.flags.writeable = False
                arrays[name] = values
    if metadata_only:
        return manifest
    return RoutingGrid(
        arrays["original_metric_dem"],
        arrays["conditioned_dem"],
        arrays["flow_direction"],
        arrays["flow_accumulation"],
        arrays["valid_mask"],
        Affine(*manifest["transform"]),
        manifest["crs"],
        manifest,
        arrays["conditioning_delta"],
    )
