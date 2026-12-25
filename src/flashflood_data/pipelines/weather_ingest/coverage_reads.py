"""Read pinned inventory and slice evidence for coverage repair."""

import json
from collections import defaultdict
from datetime import UTC, datetime

from flashflood_data.storage.iceberg import require_snapshot


def utc_timestamp(value: object) -> datetime:
    if isinstance(value, datetime):
        parsed = value
    else:
        parsed = datetime.fromisoformat(str(value))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def discover_coverage_inventory(catalog, inventory, source_id, snapshot_refs, *, discover_inventory):
    """Pin each evidence table and index available rows by window for reuse."""
    from pyiceberg.exceptions import NoSuchTableError

    names = (
        "meta.source_objects", "bronze.weather_raster_slice",
        "meta.lineage_edges", "meta.pipeline_runs",
    )
    if snapshot_refs is not None and set(snapshot_refs) != set(names):
        raise ValueError("repair discovery requires the complete input snapshot mapping")
    refs = {} if snapshot_refs is None else dict(snapshot_refs)
    for name in names:
        try:
            table = (
                inventory.table if name == "meta.source_objects"
                else catalog.load_table(tuple(name.split(".")))
            )
            table.refresh()
        except NoSuchTableError as error:
            if refs.get(name) is not None:
                raise ValueError(f"repair discovery snapshot unavailable: {name}") from error
            refs[name] = None
            continue
        if snapshot_refs is None:
            snapshot = table.current_snapshot()
            refs[name] = None if snapshot is None else int(snapshot.snapshot_id)
        if refs[name] is not None:
            if type(refs[name]) is not int:
                raise ValueError(f"invalid repair discovery snapshot: {name}")
            require_snapshot(table, refs[name], name)
    discover = getattr(inventory, "iter_available_objects", inventory.available_objects)
    rows = (
        () if not discover_inventory or refs["meta.source_objects"] is None else discover(
            source_id, snapshot_id=refs["meta.source_objects"]
        )
    )
    index = defaultdict(list)
    for row in rows:
        try:
            selection = json.loads(row.selection_json)
            identity = (
                str(selection["stream_id"]), utc_timestamp(selection["window_start"]).isoformat(),
                utc_timestamp(selection["window_end"]).isoformat(),
            )
        except (ValueError, TypeError, KeyError):
            continue
        index[identity].append(row)
    return refs, index


def read_coverage_slice_evidence(table_store, object_ids: tuple[str, ...], *, snapshot_refs=None):
    """Batch indexed metadata reads; never read weather value arrays."""
    if not object_ids:
        return [], {"bronze.weather_raster_slice": None}
    helper = getattr(table_store, "coverage_slice_evidence", None)
    if callable(helper) and snapshot_refs is None:
        return helper(object_ids)
    from pyiceberg.exceptions import NoSuchTableError
    from pyiceberg.expressions import In

    name = "bronze.weather_raster_slice"
    if snapshot_refs is not None and snapshot_refs[name] is None:
        return [], {name: None}
    catalog = table_store.catalog
    try:
        table = catalog.load_table(("bronze", "weather_raster_slice"))
    except NoSuchTableError as error:
        if snapshot_refs is not None:
            raise ValueError(f"repair discovery snapshot unavailable: {name}") from error
        return [], {"bronze.weather_raster_slice": None}
    table.refresh()
    if snapshot_refs is None:
        snapshot = table.current_snapshot()
        if snapshot is None:
            return [], {name: None}
        snapshot_id = int(snapshot.snapshot_id)
    else:
        snapshot_id = snapshot_refs[name]
        require_snapshot(table, snapshot_id, name)
    rows = []
    # ERA5 repeats the same cell selection for every variable/hour. Do not
    # retain millions of independent Python integer lists during an audit.
    selections = {}
    scalars = {}
    for offset in range(0, len(object_ids), 500):
        scan = table.scan(
            snapshot_id=snapshot_id,
            row_filter=In("object_id", object_ids[offset : offset + 500]),
            selected_fields=(
                "object_id",
                "slice_id",
                "variable",
                "valid_time",
                "spatial_scope_id",
                "source_grid_version",
                "cell_indices",
                "window_start",
                "window_end",
                "source_revision",
            ),
        )
        for batch in scan.to_arrow_batch_reader():
            # Arrow batches can be large; bound Python decoding separately.
            for start in range(0, batch.num_rows, 512):
                for row in batch.slice(start, 512).to_pylist():
                    indices = row.get("cell_indices")
                    if isinstance(indices, (list, tuple)) and all(
                        type(index) is int for index in indices
                    ):
                        key = tuple(indices)
                        row["cell_indices"] = selections.setdefault(key, key)
                    for field in (
                        "object_id",
                        "variable",
                        "spatial_scope_id",
                        "source_grid_version",
                    ):
                        value = row.get(field)
                        if isinstance(value, str):
                            row[field] = scalars.setdefault(value, value)
                    rows.append(row)
    return rows, {name: snapshot_id}
