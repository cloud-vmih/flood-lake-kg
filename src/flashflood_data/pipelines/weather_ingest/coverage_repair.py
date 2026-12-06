"""Read-only spatial coverage audits and immutable, explicitly bounded repair plans.

No cursor or dataset writes occur here. Scientific nodata is independent from the
presence of a cell: evidence projects cell IDs and metadata, never raster values.
"""

import json
from collections import defaultdict
from collections.abc import Iterable, Mapping
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from pathlib import Path

from flashflood_data.pipelines.weather_ingest.grids import GridRegistration

REPAIR_PLAN_VERSION = "weather-coverage-repair-v1"
REPAIR_ACTIONS = frozenset(
    {
        "skip_complete",
        "reparse_raw",
        "rescope_cached_provider",
        "fetch_provider",
        "unrecoverable",
    }
)


def _utc(value: object) -> datetime:
    parsed = value if isinstance(value, datetime) else datetime.fromisoformat(str(value))
    if parsed.tzinfo is None or parsed.utcoffset() != UTC.utcoffset(parsed):
        raise ValueError("coverage repair bounds must be timezone-aware UTC")
    return parsed


def _get(row, name: str, default=None):
    return row.get(name, default) if isinstance(row, Mapping) else getattr(row, name, default)


def _indices(value) -> frozenset[int] | None:
    if not isinstance(value, (tuple, list)) or not value:
        return None
    if any(not isinstance(i, int) or isinstance(i, bool) or i < 0 for i in value):
        return None
    if len(set(value)) != len(value):
        return None
    return frozenset(value)


def complete_slice_evidence(
    rows: Iterable[Mapping[str, object]],
    required: set[int],
    variables: Iterable[str],
    grid_version: str,
    *,
    source_id: str = "",
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    options: Mapping[str, object] | None = None,
    step_minutes: int = 60,
) -> bool:
    """Prove actual cells for each expected variable/time, independently of nodata.

    Object windows are acquisition chunks: GSMaP has one observation at the end,
    ERA5 requests hourly instants in [start, end), and IFS holds an hourly forecast
    horizon rather than just its six-hour cycle acquisition window.
    """
    rows, variables = tuple(rows), tuple(variables)
    if not rows or not variables:
        return False
    if not all(
        required <= (_indices(row.get("cell_indices")) or frozenset())
        and row.get("source_grid_version") == grid_version
        for row in rows
    ):
        return False
    if window_start is None or window_end is None:
        return False
    lower, upper = _utc(window_start), _utc(window_end)
    if source_id == "gsmap":
        expected = {upper}
    elif source_id == "era5_land":
        if step_minutes < 1:
            return False
        expected = set()
        cursor = lower
        while cursor < upper:
            expected.add(cursor)
            cursor += timedelta(minutes=step_minutes)
    elif source_id == "ifs_openmeteo":
        hours = int((options or {}).get("forecast_hours", 360))
        expected = {lower + timedelta(hours=i) for i in range(hours)}
    else:
        return False
    try:
        observed = {(str(row.get("variable")), _utc(row["valid_time"])) for row in rows}
    except (KeyError, ValueError, TypeError):
        return False
    return bool(expected) and all(
        (variable, time) in observed for variable in variables for time in expected
    )


def _silver_dependencies(inventory, by_object, selection, row, required, grid_version, scope_id):
    """Report boundary evidence only; dependencies never enter executable items."""
    if _get(row, "source_id") != "era5_land":
        return ()
    variables = sorted(
        set(selection.get("variables", ()))
        & {"total_precipitation", "surface_runoff", "sub_surface_runoff"}
    )
    if not variables:
        return ()
    lower, upper = _utc(selection["window_start"]), _utc(selection["window_end"])
    month = lower.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    dependencies = []
    candidates = []
    superseded = set()
    for candidate in inventory:
        if _get(candidate, "status", "available") != "available":
            continue
        try:
            metadata = json.loads(_get(candidate, "provider_metadata_json", "{}"))
            candidate_selection = json.loads(_get(candidate, "selection_json", "{}"))
            if not isinstance(metadata, dict) or not isinstance(candidate_selection, dict):
                continue
        except (ValueError, TypeError):
            continue
        if metadata.get("supersedes_object_id"):
            superseded.add(str(metadata["supersedes_object_id"]))
        if (
            not metadata.get("superseded_by_object_id")
            and candidate_selection.get("spatial_scope_id") == scope_id
        ):
            candidates.append(candidate)
    while month < upper:
        if month >= lower:
            previous = month - timedelta(hours=1)
            proven = set()
            objects = set()
            for candidate in candidates:
                if str(_get(candidate, "object_id")) in superseded:
                    continue
                if (
                    _get(candidate, "source_id"),
                    _get(candidate, "source_version"),
                    _get(candidate, "product"),
                ) != (_get(row, "source_id"), _get(row, "source_version"), _get(row, "product")):
                    continue
                for evidence in by_object[str(_get(candidate, "object_id"))]:
                    try:
                        valid = _utc(evidence["valid_time"])
                    except (KeyError, ValueError, TypeError):
                        continue
                    if (
                        valid == previous
                        and evidence.get("spatial_scope_id", scope_id) == scope_id
                        and evidence.get("source_grid_version") == grid_version
                        and required <= (_indices(evidence.get("cell_indices")) or frozenset())
                    ):
                        proven.add(str(evidence.get("variable")))
                        objects.add(str(_get(candidate, "object_id")))
            dependencies.append(
                {
                    "kind": "era5_previous_month_final_hour",
                    "valid_time": previous.isoformat(),
                    "variables": variables,
                    "status": "proven" if set(variables) <= proven else "unknown",
                    "evidence_object_ids": sorted(objects),
                    "recovery_window_start": previous.replace(day=1, hour=0).isoformat(),
                    "recovery_window_end": month.isoformat(),
                    "estimated_bytes": None,
                    "automatic_download": False,
                }
            )
        month = (month.replace(day=28) + timedelta(days=4)).replace(day=1)
    return tuple(dependencies)


@dataclass(frozen=True)
class CoverageRepairItem:
    source_id: str
    stream_id: str
    asset_id: str
    object_id: str | None
    window_start: datetime
    window_end: datetime
    requirement_digest: str
    missing_indices: tuple[int, ...]
    action: str
    variables: tuple[str, ...] = ()
    object_uri: str | None = None
    object_checksum: str | None = None
    estimated_bytes: int | None = None
    source_version: str = ""
    product: str = ""
    options: dict[str, object] = field(default_factory=dict)
    cache_evidence: dict[str, object] = field(default_factory=dict)
    observed_indices: tuple[int, ...] = ()
    silver_dependencies: tuple[dict[str, object], ...] = ()
    data_complete: bool = False
    publication_complete: bool | None = None


def plan_coverage_repairs(
    inventory,
    slice_evidence,
    grid: GridRegistration,
    *,
    start: datetime,
    end: datetime,
    limit: int,
    provider_cache: Mapping[str, Mapping[str, object]] | None = None,
    provider_available: bool = True,
    legacy_scope_ids: Iterable[str] = (),
    stream_steps: Mapping[str, int] | None = None,
    published_object_ids: set[str] | None = None,
) -> tuple[CoverageRepairItem, ...]:
    """Audit ingested windows, ignoring time watermarks and never inventing history.

    ``slice_evidence`` must be projected from the pinned Bronze snapshot, keyed by
    object_id. Raw index evidence comes from an audited payload or the immutable
    manifest's cell_indices. A full provider cache additionally needs checksum and
    coordinate verification. A scoped Raw payload cannot supply discarded cells.
    """
    start, end = _utc(start), _utc(end)
    if end <= start:
        raise ValueError("coverage repair end must follow start")
    if limit < 1:
        raise ValueError("coverage repair limit must be positive")
    inventory = tuple(inventory)
    required = set(grid.cell_index_by_grid_id.values())
    by_object = defaultdict(list)
    for evidence in slice_evidence:
        by_object[str(evidence["object_id"])].append(evidence)
    candidates = []
    for row in inventory:
        try:
            selection = json.loads(_get(row, "selection_json", "{}"))
            lower, upper = _utc(selection["window_start"]), _utc(selection["window_end"])
        except (ValueError, KeyError, TypeError):
            continue
        if upper <= start or lower >= end or _get(row, "source_type") != "dynamic":
            continue
        if selection.get("spatial_scope_id") not in {grid.scope_id, *legacy_scope_ids}:
            continue
        if selection.get("source_grid_version") != grid.source_grid_version:
            continue
        candidates.append((lower, upper, str(_get(row, "object_id")), row, selection))
    items = []
    for lower, upper, object_id, row, selection in sorted(candidates, key=lambda x: x[:3]):
        variables = tuple(map(str, selection.get("variables", ())))
        evidence = by_object[object_id]
        observed = required.copy()
        if not evidence or not set(variables) <= {str(e.get("variable")) for e in evidence}:
            observed.clear()
        for entry in evidence:
            observed.intersection_update(_indices(entry.get("cell_indices")) or ())
        missing = tuple(sorted(required - observed))
        cache = dict((provider_cache or {}).get(object_id, {}))
        data_complete = complete_slice_evidence(
            evidence,
            required,
            variables,
            grid.source_grid_version,
            source_id=str(_get(row, "source_id")),
            window_start=lower,
            window_end=upper,
            options=selection.get("options", {}),
            step_minutes=(stream_steps or {}).get(str(selection["stream_id"]), 60),
        )
        if data_complete:
            action = (
                "skip_complete"
                if published_object_ids is None or object_id in published_object_ids
                else "reparse_raw"
            )
        elif required <= (_indices(selection.get("cell_indices")) or frozenset()):
            action = "reparse_raw"
        elif (
            cache.get("checksum_verified") is True
            and cache.get("coordinates_verified") is True
            and required <= (_indices(cache.get("cell_indices")) or frozenset())
            and cache.get("checksum")
            and cache.get("uri")
        ):
            action = "rescope_cached_provider"
        elif provider_available:
            action = "fetch_provider"
        else:
            action = "unrecoverable"
        items.append(
            CoverageRepairItem(
                source_id=str(_get(row, "source_id")),
                stream_id=str(selection["stream_id"]),
                asset_id=str(_get(row, "asset_id")),
                object_id=object_id,
                window_start=lower,
                window_end=upper,
                requirement_digest=grid.cell_selection_digest,
                missing_indices=missing,
                action=action,
                variables=variables,
                object_uri=_get(row, "object_uri"),
                object_checksum=_get(row, "checksum"),
                estimated_bytes=(
                    _get(row, "size_bytes")
                    if action == "reparse_raw"
                    else cache.get("size_bytes")
                    if action == "rescope_cached_provider"
                    else None
                ),
                source_version=str(_get(row, "source_version", "")),
                product=str(_get(row, "product", "")),
                options=dict(selection.get("options", {})),
                cache_evidence=cache if action == "rescope_cached_provider" else {},
                observed_indices=tuple(sorted(observed)),
                data_complete=data_complete,
                publication_complete=(
                    None if published_object_ids is None else object_id in published_object_ids
                ),
                silver_dependencies=_silver_dependencies(
                    inventory,
                    by_object,
                    selection,
                    row,
                    required,
                    grid.source_grid_version,
                    grid.scope_id,
                ),
            )
        )
    # Immutable revisions share one logical observation. A fully covered revision
    # supersedes an incomplete one regardless of checksum or asset-token order.
    groups = defaultdict(list)
    for item in items:
        semantic_options = {
            key: value for key, value in item.options.items() if key != "aoi_bounds"
        }
        if semantic_options.get("value_kind") == "preceding_hour_sum" and item.source_id == "gsmap":
            semantic_options["value_kind"] = "rate"
        key = (
            item.source_id,
            item.source_version,
            item.stream_id,
            item.product,
            item.window_start,
            item.window_end,
            item.variables,
            _canonical(semantic_options),
        )
        groups[key].append(item)
    selected = []
    priority = {
        "skip_complete": 0,
        "reparse_raw": 1,
        "rescope_cached_provider": 2,
        "fetch_provider": 3,
        "unrecoverable": 4,
    }
    for revisions in groups.values():
        selected.append(
            min(revisions, key=lambda item: (priority[item.action], not item.data_complete))
        )
    complete = [item for item in selected if item.action == "skip_complete"]
    repairs = [item for item in selected if item.action != "skip_complete"][:limit]
    return tuple(
        sorted([*complete, *repairs], key=lambda item: (item.window_start, item.stream_id))
    )


def _canonical(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def repair_plan_document(
    items,
    grid: GridRegistration,
    *,
    source_id: str,
    input_snapshots: Mapping[str, object] | None = None,
) -> dict[str, object]:
    """Return a self-contained checksum envelope with pinned input evidence."""
    documents = []
    for item in items:
        document = asdict(item)
        document["window_start"] = item.window_start.isoformat()
        document["window_end"] = item.window_end.isoformat()
        documents.append(document)
    payload = json.loads(
        _canonical(
            {
                "version": REPAIR_PLAN_VERSION,
                "source_id": source_id,
                "grid": grid.to_document(),
                "input_snapshots": dict(input_snapshots or {}),
                "items": documents,
            }
        )
    )
    return {"payload": payload, "checksum": sha256(_canonical(payload)).hexdigest()}


def read_repair_plan(source: bytes | Path) -> dict[str, object]:
    """Reject unknown or modified plans before any provider or dataset operation."""
    document = json.loads(source.read_bytes() if isinstance(source, Path) else source)
    payload = document.get("payload", {})
    if document.get("checksum") != sha256(_canonical(payload)).hexdigest():
        raise ValueError("coverage repair plan checksum mismatch")
    if payload.get("version") != REPAIR_PLAN_VERSION:
        raise ValueError("unknown coverage repair plan version")
    grid = GridRegistration.from_document(payload["grid"])
    identities = set()
    for item in payload["items"]:
        if item["action"] not in REPAIR_ACTIONS:
            raise ValueError("unknown coverage repair action")
        if item["requirement_digest"] != grid.cell_selection_digest:
            raise ValueError("coverage repair requirement mismatch")
        if item["source_id"] != payload["source_id"]:
            raise ValueError("coverage repair source mismatch")
        if _utc(item["window_end"]) <= _utc(item["window_start"]):
            raise ValueError("invalid coverage repair window")
        identity = item["object_id"]
        if identity in identities:
            raise ValueError("duplicate coverage repair object")
        identities.add(identity)
    return document


def write_repair_plan(document: Mapping[str, object], output: Path) -> Path:
    """Create an immutable local artifact; an identical retry is safe."""
    content = _canonical(document)
    read_repair_plan(content)
    output.parent.mkdir(parents=True, exist_ok=True)
    try:
        with output.open("xb") as stream:
            stream.write(content)
    except FileExistsError:
        if output.read_bytes() != content:
            raise ValueError("immutable coverage repair plan already exists") from None
    return output
