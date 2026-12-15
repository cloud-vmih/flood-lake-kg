"""Production dependency composition and restart-safe weather planning."""

import json
import logging
import os
import re
import shutil
import tempfile
from collections import defaultdict
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from pathlib import Path, PurePosixPath
from types import SimpleNamespace
from urllib.parse import urlsplit

from flashflood_data.core.lakehouse import LakehouseSettings
from flashflood_data.core.paths import ProjectPaths
from flashflood_data.pipelines.weather_ingest.bronze import WeatherBronzeService
from flashflood_data.pipelines.weather_ingest.changes import (
    SLICE_EVIDENCE_FIELDS,
    WeatherChangeStore,
    make_bronze_changes,
)
from flashflood_data.pipelines.weather_ingest.config import load_weather_config
from flashflood_data.pipelines.weather_ingest.coverage_repair import (
    complete_slice_evidence,
    plan_coverage_repairs,
    read_repair_plan,
    repair_plan_document,
)
from flashflood_data.pipelines.weather_ingest.fetch_audit import FetchAttemptSpool
from flashflood_data.pipelines.weather_ingest.grids import (
    GridDefinition,
    GridRegistration,
    WeatherGridRegistry,
    _load_geometry,
    _scope_id,
    build_grid_rows,
    cell_selection_digest,
    grid_definition_for_provider,
)
from flashflood_data.pipelines.weather_ingest.landing import WeatherLandingService
from flashflood_data.pipelines.weather_ingest.lifecycle import ObjectLifecycleStore
from flashflood_data.pipelines.weather_ingest.live import (
    IFS_LIVE_STREAM,
    NOW_LIVE_CURSOR,
    advance_now_cursor,
    live_ifs_stream,
    plan_live_weather,
)
from flashflood_data.pipelines.weather_ingest.models import (
    FetchAttemptRecord,
    FetchedWeatherObject,
    IngestWatermark,
    PlannedWeatherObject,
    ScopedWeatherObject,
    WeatherPipelineConfig,
)
from flashflood_data.pipelines.weather_ingest.planner import (
    advance_contiguous_cursor,
    matches_legacy_gsmap_rate_options,
    operational_start,
    plan_expected_objects,
    provider_safe_end,
    select_missing_or_overlap,
)
from flashflood_data.pipelines.weather_ingest.providers.era5_land import Era5LandProvider
from flashflood_data.pipelines.weather_ingest.providers.gfs_surface import GfsSurfaceProvider
from flashflood_data.pipelines.weather_ingest.providers.gsmap import GsmapProvider
from flashflood_data.pipelines.weather_ingest.providers.ifs_openmeteo import IfsOpenMeteoProvider
from flashflood_data.pipelines.weather_ingest.providers.pdir_now import PdirNowProvider
from flashflood_data.pipelines.weather_ingest.subset import (
    _checksum,
    scope_fetched_object,
    scoped_payload_evidence,
)
from flashflood_data.pipelines.weather_ingest.watermarks import IngestWatermarkStore
from flashflood_data.shared.metadata.service import MetaRecorder
from flashflood_data.shared.quality import (
    DataQualityBlock,
    ObjectRejection,
    QualityAuditContext,
    QualityEvaluation,
    QualityFinding,
    QuarantineRepository,
    load_quality_policy,
    quality_rows,
)
from flashflood_data.storage.iceberg import (
    SourceObjectInventory,
    load_polaris_catalog,
    require_snapshot,
)
from flashflood_data.storage.iceberg_tables import IcebergTableStore
from flashflood_data.storage.object_store import ObjectPublisher, PyArrowS3ObjectStore


def _datetime(value: object) -> datetime:
    if isinstance(value, datetime):
        parsed = value
    else:
        parsed = datetime.fromisoformat(str(value))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _repair_logical_key(source_id, source_version, product, selection):
    """Identify a request independently of Raw revision and spatial subset."""
    lower = _datetime(selection["window_start"])
    options = {key: value for key, value in selection.get("options", {}).items() if key != "aoi_bounds"}
    if source_id == "gsmap" and options.get("value_kind") == "preceding_hour_sum":
        options["value_kind"] = "rate"
    cycle = str(selection.get("source_cycle_id", lower.strftime("%Y%m%dT%H%MZ")))
    if cycle in {lower.isoformat(), lower.strftime("%Y-%m-%dT%H:%M:%SZ")}:
        cycle = lower.strftime("%Y%m%dT%H%MZ")
    return (
        str(source_id), str(source_version), str(product), str(selection["stream_id"]),
        lower, _datetime(selection["window_end"]), tuple(selection["variables"]), cycle,
        json.dumps(options, sort_keys=True, separators=(",", ":")),
    )


def _matches_planned_object(row, planned: PlannedWeatherObject) -> bool:
    """Require one inventory row to match the full planned request contract."""
    if (
        row.source_type != "dynamic"
        or (planned.cell_selection_digest is None and row.asset_id != planned.asset_id)
        or row.source_version != planned.source_version
        or row.product != planned.product
    ):
        return False
    try:
        selection = json.loads(row.selection_json)
    except (TypeError, json.JSONDecodeError):
        return False
    if (
        planned.source_id == "gsmap"
        and isinstance(selection.get("options"), dict)
        and matches_legacy_gsmap_rate_options(selection["options"], planned.options)
    ):
        selection["options"] = planned.options
    if planned.cell_selection_digest is not None:
        try:
            actual = cell_selection_digest(
                str(selection["source_grid_version"]), selection["cell_indices"]
            )
        except (ValueError, TypeError, KeyError):
            return False
        if str(selection["source_grid_version"]) != planned.source_grid_version:
            return False
        if not set(planned.cell_indices) <= set(selection["cell_indices"]):
            return False
        if selection.get("cell_selection_digest", actual) != actual:
            return False
        # A complete legacy superset can satisfy the new requirement even when
        # the provider request's bounding box was wider than today's scope.
        selection["options"] = {
            key: value for key, value in selection.get("options", {}).items() if key != "aoi_bounds"
        }
    expected = {
        "stream_id": planned.stream_id,
        "spatial_scope_id": planned.spatial_scope_id,
        "window_start": planned.window.start.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "window_end": planned.window.end.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "variables": list(planned.variables),
        "options": (
            {key: value for key, value in planned.options.items() if key != "aoi_bounds"}
            if planned.cell_selection_digest
            else planned.options
        ),
    }
    return all(
        json.dumps(selection.get(key), sort_keys=True, separators=(",", ":"))
        == json.dumps(value, sort_keys=True, separators=(",", ":"))
        for key, value in expected.items()
    )


def _aoi_bounds(root: Path, configured: Path) -> tuple[float, float, float, float]:
    import geopandas as gpd

    path = configured if configured.is_absolute() else root / configured
    if not path.is_file():
        raise FileNotFoundError(
            f"dynamic weather AOI is missing: {path}; build the L12 AOI before enabling DAGs"
        )
    frame = gpd.read_parquet(path, columns=["geometry"])
    if frame.empty or frame.crs is None:
        raise ValueError("dynamic weather AOI must contain a georeferenced geometry")
    wgs84 = frame if frame.crs.to_epsg() == 4326 else frame.to_crs("EPSG:4326")
    west, south, east, north = map(float, wgs84.total_bounds)
    return west, south, east, north


@dataclass
class WeatherRuntime:
    """Source-independent façade used by small Airflow task boundaries."""

    root: Path
    config: WeatherPipelineConfig
    settings: LakehouseSettings
    inventory: SourceObjectInventory
    table_store: IcebergTableStore
    meta: MetaRecorder
    object_store: PyArrowS3ObjectStore
    config_path: Path | None = None

    @property
    def watermarks(self) -> IngestWatermarkStore:
        return IngestWatermarkStore(self.table_store)

    @property
    def pipeline_id(self) -> str:
        """Stable identity separating staging for DAGs that share a source ID."""
        streams = ",".join(sorted(stream.stream_id for stream in self.config.streams))
        return (
            f"{self.config.source_id}:{self.config.source_version}:{self.config.provider}:{streams}"
        )

    def start_repair_campaign(
        self, *, start: datetime, end: datetime, limit: int, strategy: str | None = None
    ) -> dict:
        from flashflood_data.pipelines.weather_ingest.repair_campaign import RepairCampaign

        self._validate_scope_bundle(allow_legacy=False)
        options = {} if strategy is None else {"strategy": strategy}
        return RepairCampaign(self).start_repair_campaign(
            start=start, end=end, limit=limit, **options
        )

    def repair_campaign_plan(
        self, *, campaign_id: str, batch_sequence: int, run_id: str, grid: GridRegistration
    ) -> dict:
        from flashflood_data.pipelines.weather_ingest.repair_campaign import RepairCampaign

        return RepairCampaign(self).repair_campaign_plan(
            campaign_id=campaign_id, batch_sequence=batch_sequence, run_id=run_id, grid=grid
        )

    def continue_repair_campaign(self, plan: dict, *, run_id: str) -> dict:
        from flashflood_data.pipelines.weather_ingest.repair_campaign import RepairCampaign

        return RepairCampaign(self).continue_repair_campaign(plan, run_id=run_id)

    def assert_no_active_repair_campaign(self) -> None:
        if self.config.provider in {"pdir_now", "gfs_surface"}:
            # These streams use the regular backfill planner.
            return

        from flashflood_data.pipelines.weather_ingest.repair_campaign import RepairCampaign

        RepairCampaign(self).assert_no_active_repair_campaign()

    def run_staging_dir(self, run_id: str) -> Path:
        """Return a credential-free and path-safe directory for one pipeline run."""
        pipeline_token = sha256(self.pipeline_id.encode("utf-8")).hexdigest()[:24]
        run_token = sha256(run_id.encode("utf-8")).hexdigest()[:24]
        return self.settings.staging_root / "weather" / "runs" / pipeline_token / run_token

    def stream(self, stream_id: str):
        if stream_id == IFS_LIVE_STREAM and self.config.provider == "ifs_openmeteo":
            return live_ifs_stream(self.config.streams[0])
        try:
            return next(stream for stream in self.config.streams if stream.stream_id == stream_id)
        except StopIteration as error:
            raise ValueError(f"unknown weather stream: {stream_id}") from error

    def ensure_source_grid(self) -> GridRegistration:
        """Register the provider's stable national grid and current AOI membership."""
        return WeatherGridRegistry(self.table_store, self.root).ensure_grid(
            definition=self._source_grid_definition(),
            grid_scope_path=self.config.grid_scope_path,
            aoi_path=self.config.aoi_path,
            spatial_scope_name=self.config.spatial_scope_name,
        )

    def find_registered_source_grid(self) -> GridRegistration | None:
        """Read the current grid and scope from Iceberg when already registered."""
        return WeatherGridRegistry(self.table_store, self.root).find_registered_grid(
            definition=self._source_grid_definition(),
            grid_scope_path=self.config.grid_scope_path,
            aoi_path=self.config.aoi_path,
            spatial_scope_name=self.config.spatial_scope_name,
        )

    def _source_grid_definition(self) -> GridDefinition:
        self._validate_scope_bundle(allow_legacy=False)
        resolutions = {
            float(stream.options.get("grid_resolution_degrees", 0.1))
            for stream in self.config.streams
        }
        if len(resolutions) != 1:
            raise ValueError("all streams in one weather source must share a grid")
        return grid_definition_for_provider(self.config.provider, resolutions.pop())

    def _validate_scope_bundle(self, *, allow_legacy: bool):
        aoi = self.root / self.config.aoi_path
        if aoi.name == "hydrological_aoi.geoparquet":
            from flashflood_data.pipelines.study_area.diagnostics import validate_aoi_bundle

            return validate_aoi_bundle(aoi.parent, allow_legacy=allow_legacy)
        return None

    def read_source_grid(self) -> GridRegistration:
        """Compute current full local requirement without publishing registry rows."""
        self._validate_scope_bundle(allow_legacy=True)
        resolution = {
            float(s.options.get("grid_resolution_degrees", 0.1)) for s in self.config.streams
        }
        if len(resolution) != 1:
            raise ValueError("all weather streams must share a grid")
        definition = grid_definition_for_provider(self.config.provider, resolution.pop())
        geometry = _load_geometry(self.root, self.config.aoi_path)
        scope = _scope_id(self.config.spatial_scope_name, geometry)
        rows = build_grid_rows(definition, geometry, scope)
        return GridRegistration(
            definition.source_grid_version,
            scope,
            {str(row["source_grid_id"]): int(row["cell_index"]) for row in rows},
            definition,
        )

    @contextmanager
    def repair_discovery_session(
        self, snapshot_refs: dict[str, int | None] | None = None,
        *, discover_inventory: bool = True,
    ):
        """Pin each evidence table separately and discover inventory once per audit."""
        from pyiceberg.exceptions import NoSuchTableError

        active = getattr(self, "_repair_discovery", None)
        if active is not None:
            if snapshot_refs is not None and snapshot_refs != active["snapshots"]:
                raise ValueError("cannot change snapshots inside repair discovery session")
            yield dict(active["snapshots"])
            return
        names = (
            "meta.source_objects", "bronze.weather_raster_slice",
            "meta.lineage_edges", "meta.pipeline_runs",
        )
        if snapshot_refs is not None and set(snapshot_refs) != set(names):
            raise ValueError("repair discovery requires the complete input snapshot mapping")
        refs = {} if snapshot_refs is None else dict(snapshot_refs)
        tables = {}
        for name in names:
            try:
                table = (
                    self.inventory.table if name == "meta.source_objects"
                    else self.table_store.catalog.load_table(tuple(name.split(".")))
                )
                table.refresh()
            except NoSuchTableError as error:
                if refs.get(name) is not None:
                    raise ValueError(f"repair discovery snapshot unavailable: {name}") from error
                refs[name] = None
                continue
            tables[name] = table
            if snapshot_refs is None:
                snapshot = table.current_snapshot()
                refs[name] = None if snapshot is None else int(snapshot.snapshot_id)
            if refs[name] is not None:
                if type(refs[name]) is not int:
                    raise ValueError(f"invalid repair discovery snapshot: {name}")
                require_snapshot(table, refs[name], name)
        discover = getattr(self.inventory, "iter_available_objects", self.inventory.available_objects)
        rows = (
            () if not discover_inventory or refs["meta.source_objects"] is None else discover(
                self.config.source_id, snapshot_id=refs["meta.source_objects"]
            )
        )
        index = defaultdict(list)
        for row in rows:
            try:
                selection = json.loads(row.selection_json)
                identity = (
                    str(selection["stream_id"]), _datetime(selection["window_start"]).isoformat(),
                    _datetime(selection["window_end"]).isoformat(),
                )
            except (ValueError, TypeError, KeyError):
                continue
            index[identity].append(row)
        self._repair_discovery = {"snapshots": refs, "tables": tables, "index": index}
        try:
            yield dict(refs)
        finally:
            del self._repair_discovery

    def coverage_inventory_rows(self):
        """Reuse initial discovery when freezing campaign windows."""
        session = getattr(self, "_repair_discovery", None)
        if session is None:
            return self.inventory.available_objects(self.config.source_id)
        return (row for rows in session["index"].values() for row in rows)

    def _coverage_evidence(self, object_ids: tuple[str, ...]):
        """Batch indexed metadata reads; never read weather value arrays."""
        if not object_ids:
            return [], {"bronze.weather_raster_slice": None}
        session = getattr(self, "_repair_discovery", None)
        helper = getattr(self.table_store, "coverage_slice_evidence", None)
        if callable(helper) and session is None:
            return helper(object_ids)
        from pyiceberg.exceptions import NoSuchTableError
        from pyiceberg.expressions import In

        name = "bronze.weather_raster_slice"
        if session is not None and session["snapshots"][name] is None:
            return [], {name: None}
        catalog = self.table_store.catalog
        try:
            table = catalog.load_table(("bronze", "weather_raster_slice"))
        except NoSuchTableError as error:
            if session is not None:
                raise ValueError(f"repair discovery snapshot unavailable: {name}") from error
            return [], {"bronze.weather_raster_slice": None}
        table.refresh()
        snapshot = (
            table.current_snapshot() if session is None
            else SimpleNamespace(snapshot_id=session["snapshots"][name])
        )
        if snapshot is None:
            return [], {"bronze.weather_raster_slice": None}
        if session is not None:
            require_snapshot(table, snapshot.snapshot_id, name)
        rows = []
        # ERA5 repeats the same cell selection for every variable/hour. Do not
        # retain millions of independent Python integer lists during an audit.
        selections = {}
        scalars = {}
        for offset in range(0, len(object_ids), 500):
            scan = table.scan(
                snapshot_id=snapshot.snapshot_id,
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
        return rows, {"bronze.weather_raster_slice": int(snapshot.snapshot_id)}

    def _published_coverage_objects(self, object_ids: tuple[str, ...]) -> set[str]:
        if not object_ids:
            return set()
        # Publication inspection does not need policy loading, staging or lifecycle
        # writes. The service reads only these object IDs and their referenced runs.
        service = WeatherBronzeService(
            inventory=self.inventory,
            object_store=self.object_store,
            writer=self.table_store,
            meta=self.meta,
            lifecycle=None,
            raw_bucket=getattr(self.settings, "raw_bucket", "raw"),
            staging_root=getattr(self.settings, "staging_root", self.root),
            catalog_name=getattr(self.settings, "polaris_catalog", "flood_lakehouse"),
        )
        session = getattr(self, "_repair_discovery", None)
        options = {} if session is None else {"snapshot_refs": session["snapshots"]}
        return service.published_object_ids(
            object_ids, getattr(self.config, "parser_version", ""), **options
        )

    def coverage_repair_report(
        self,
        *,
        start: datetime,
        end: datetime,
        limit: int,
        grid: GridRegistration | None = None,
        eligible_windows: list[list[str]] | None = None,
        enrichment_limit: int | None = None,
        metadata_only: bool = False,
        candidate_object_ids: list[str] | None = None,
        eligible_logical_identities: list[dict] | None = None,
    ) -> dict[str, object]:
        """Build a read-only spatial audit and bounded executable repair artifact."""
        if limit < 1 or end <= start or start.tzinfo is None or end.tzinfo is None:
            raise ValueError("coverage report requires UTC bounds and a positive limit")
        grid = grid or self.read_source_grid()
        rows = []
        aliases = set()
        # Read predecessor metadata in the same pinned batch, without adding it
        # to the executable repair scope or inspecting/downloading its Raw payload.
        evidence_start = start
        if self.config.source_id == "era5_land":
            evidence_start = start.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
            evidence_start = (evidence_start - timedelta(hours=1)).replace(day=1, hour=0)
        stream_steps = {stream.stream_id: stream.step_minutes for stream in self.config.streams}
        family = re.compile(re.escape(self.config.spatial_scope_name) + r"-[0-9a-f]{16}\Z")
        eligible = None if eligible_windows is None else {tuple(w) for w in eligible_windows}
        logical_keys = None if eligible_logical_identities is None else {
            _repair_logical_key(item["source_id"], item["source_version"], item["product"], item)
            for item in eligible_logical_identities
        }
        session = getattr(self, "_repair_discovery", None)
        if session is not None:
            if eligible is not None and self.config.source_id != "era5_land":
                available = (
                    row for identity in sorted(eligible)
                    for row in session["index"].get(identity, ())
                )
            else:
                available = self.coverage_inventory_rows()
        elif candidate_object_ids is not None:
            times = tuple(sorted({
                _datetime(w[1]).strftime("%Y-%m-%dT%H:%M:%SZ")
                for w in eligible_windows or ()
            }))
            available = self.inventory.available_objects(
                self.config.source_id, object_ids=candidate_object_ids, valid_times=times
            )
        else:
            available = self.inventory.available_objects(self.config.source_id)
        for row in available:
            try:
                selection = json.loads(row.selection_json)
                scope = str(selection.get("spatial_scope_id", ""))
                lower, upper = (
                    _datetime(selection["window_start"]),
                    _datetime(selection["window_end"]),
                )
            except (ValueError, KeyError, TypeError):
                continue
            if logical_keys is not None:
                try:
                    key = _repair_logical_key(row.source_id, row.source_version, row.product, selection)
                except (ValueError, KeyError, TypeError):
                    continue
                if key not in logical_keys:
                    continue
            if (
                eligible is not None
                and (str(selection.get("stream_id")), lower.isoformat(), upper.isoformat())
                not in eligible
                and not (self.config.source_id == "era5_land" and upper <= start)
            ):
                continue
            if upper <= evidence_start or lower >= end:
                continue
            if scope != grid.scope_id and not family.fullmatch(scope):
                continue
            if scope != grid.scope_id:
                aliases.add(scope)
            rows.append(row)
        evidence, snapshots = self._coverage_evidence(tuple(row.object_id for row in rows))
        inventory_table = getattr(self.inventory, "table", None)
        if session is not None:
            snapshots.update(session["snapshots"])
        elif inventory_table is not None:
            snapshot = inventory_table.current_snapshot()
            snapshots["meta.source_objects"] = None if snapshot is None else snapshot.snapshot_id
        items = plan_coverage_repairs(
            rows,
            evidence,
            grid,
            start=start,
            end=end,
            limit=limit,
            legacy_scope_ids=aliases,
            stream_steps=stream_steps,
        )
        # Legacy rows without cell metadata need a one-time payload index audit.
        # Only bounded unresolved candidates are downloaded, into temporary files.
        published = self._published_coverage_objects(
            tuple(str(item.object_id) for item in items if item.action == "skip_complete")
        )
        unresolved_items = [item for item in items if item.action != "skip_complete"]
        if enrichment_limit is not None and not metadata_only:
            if type(enrichment_limit) is not int or enrichment_limit < 1:
                raise ValueError("coverage report enrichment limit must be positive")
            unresolved_items = unresolved_items[:enrichment_limit]
        unresolved = set() if metadata_only else {item.object_id for item in unresolved_items}
        audited_rows = []
        for row in rows:
            selection = json.loads(row.selection_json)
            if row.object_id in unresolved and "cell_indices" not in selection:
                uri = urlsplit(row.object_uri)
                if uri.scheme != "s3" or not uri.netloc or ".." in PurePosixPath(uri.path).parts:
                    raise ValueError("invalid Raw URI in coverage audit")
                key = f"{uri.netloc}/{uri.path.lstrip('/')}"
                if self.object_store.exists(key):
                    with tempfile.TemporaryDirectory(prefix="weather-coverage-") as directory:
                        local = Path(directory) / PurePosixPath(uri.path).name
                        self.object_store.download(key, local)
                        if (
                            _checksum(local) != row.checksum
                            or local.stat().st_size != row.size_bytes
                        ):
                            raise ValueError("Raw coverage audit checksum mismatch")
                        actual = scoped_payload_evidence(
                            local, row.media_type, tuple(selection["variables"])
                        )
                        selection["cell_indices"] = list(actual["cell_indices"])
                    row = row.model_copy(update={"selection_json": json.dumps(selection)})
            audited_rows.append(row)
        cache = {} if metadata_only else self._provider_cache_evidence(audited_rows, grid, unresolved)
        items = plan_coverage_repairs(
            audited_rows,
            evidence,
            grid,
            start=start,
            end=end,
            limit=limit,
            legacy_scope_ids=aliases,
            provider_cache=cache,
            stream_steps=stream_steps,
            published_object_ids=published,
        )
        document = repair_plan_document(
            items, grid, source_id=self.config.source_id, input_snapshots=snapshots
        )
        payload = document["payload"]
        if metadata_only:
            payload["candidate_object_ids"] = sorted({str(row.object_id) for row in rows})
            candidates = defaultdict(list)
            for row in rows:
                selection = json.loads(row.selection_json)
                candidates[_repair_logical_key(
                    row.source_id, row.source_version, row.product, selection
                )].append(str(row.object_id))
            for item in payload["items"]:
                item["candidate_object_ids"] = sorted(set(candidates[_repair_logical_key(
                    item["source_id"], item["source_version"], item["product"], item
                )]))
        payload["scope_migration"] = {
            "accepted_legacy_scope_ids": sorted(aliases),
            "configured_scope_family": self.config.spatial_scope_name,
        }
        payload["requested_start"] = start.isoformat()
        payload["requested_end"] = end.isoformat()
        payload["object_limit"] = limit
        payload["summary"] = {
            "audited_objects": len(rows),
            "logical_windows": len(items),
            "complete_windows": sum(i.action == "skip_complete" for i in items),
            "planned_actions": sum(i.action != "skip_complete" for i in items),
        }
        document["checksum"] = sha256(
            json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
        ).hexdigest()
        return document

    def _provider_cache_evidence(self, rows, grid, unresolved):
        """Locate original provider bytes by immutable archive checksum, once per audit."""
        target_checksums = {}
        for row in rows:
            if row.object_id not in unresolved:
                continue
            metadata = json.loads(getattr(row, "provider_metadata_json", "{}"))
            checksum = metadata.get("provider_payload_checksum")
            if checksum:
                target_checksums.setdefault(checksum, []).append(row.object_id)
        if not target_checksums:
            return {}
        staging = self.settings.staging_root.resolve()
        weather = staging / "weather"
        if not weather.is_dir():
            return {}
        evidence = {}
        for path in weather.rglob("*"):
            if not path.is_file() or path.suffix not in {".gz", ".nc", ".json"}:
                continue
            if "scoped" in path.name or "manifest" in path.name:
                continue
            resolved = path.resolve()
            if not resolved.is_relative_to(staging):
                continue
            checksum = _checksum(path)
            matches = target_checksums.get(checksum, ())
            if not matches:
                continue
            try:
                self._verify_provider_coordinates(path, grid)
            except (ValueError, KeyError, OSError):
                continue
            for object_id in matches:
                evidence[object_id] = {
                    "uri": "staging://" + path.relative_to(staging).as_posix(),
                    "checksum": checksum,
                    "size_bytes": path.stat().st_size,
                    "checksum_verified": True,
                    "coordinates_verified": True,
                    "cell_indices": sorted(grid.cell_index_by_grid_id.values()),
                }
        return evidence

    def _verify_provider_coordinates(self, path: Path, grid: GridRegistration) -> None:
        if self.config.provider == "gsmap":
            # Grid-aligned binary layout is fixed by the provider contract. The
            # gzip trailer stores uncompressed bytes; checksum pins the original.
            with path.open("rb") as stream:
                stream.seek(-4, 2)
                size = int.from_bytes(stream.read(4), "little")
            if size != grid.definition.width * grid.definition.height * 4:
                raise ValueError("cached GSMaP does not match provider grid")
        elif self.config.provider == "era5_land":
            import xarray as xr

            from flashflood_data.pipelines.weather_ingest.grids import grid_cell_center

            with xr.open_dataset(path) as dataset:
                lat = "latitude" if "latitude" in dataset.coords else "lat"
                lon = "longitude" if "longitude" in dataset.coords else "lon"
                centers = [
                    grid_cell_center(grid.definition, key) for key in grid.cell_index_by_grid_id
                ]
                dataset.sel(
                    {
                        lat: xr.DataArray([p[0] for p in centers], dims="cell"),
                        lon: xr.DataArray([p[1] for p in centers], dims="cell"),
                    },
                    method="nearest",
                    tolerance=grid.definition.resolution_x / 4,
                )
        else:
            raise ValueError("cached provider coordinates require supported verifier")

    def _read_repair_plan_uri(self, uri: str):
        parsed = urlsplit(uri)
        if parsed.scheme == "s3":
            if not parsed.netloc or ".." in PurePosixPath(parsed.path).parts:
                raise ValueError("invalid coverage repair plan URI")
            return read_repair_plan(
                self.object_store.read(f"{parsed.netloc}/{parsed.path.lstrip('/')}")
            )
        if parsed.scheme not in {"", "file"}:
            raise ValueError("unsupported coverage repair plan URI")
        return read_repair_plan(Path(parsed.path))

    def _coverage_repair_plan(
        self,
        *,
        repair_plan_uri: str,
        requested_limit: str,
        grid: GridRegistration,
        requested_start: str,
        requested_end: str,
    ):
        if not requested_limit:
            raise ValueError("coverage repair requires explicit object limit")
        limit = int(requested_limit)
        maximum = {"gsmap": 168, "era5_land": 1}.get(self.config.provider, 24)
        if limit < 1 or limit > maximum:
            raise ValueError(f"coverage repair object limit must be within 1..{maximum}")
        if not repair_plan_uri:
            raise ValueError("coverage repair requires repair_plan_uri")
        document = self._read_repair_plan_uri(repair_plan_uri)
        payload = document["payload"]
        pinned_grid = GridRegistration.from_document(payload["grid"])
        if payload["source_id"] != self.config.source_id or pinned_grid != grid:
            raise ValueError("coverage repair plan does not match current source/grid requirement")
        actions = [i for i in payload["items"] if i["action"] != "skip_complete"]
        if requested_start or requested_end:
            if not requested_start or not requested_end:
                raise ValueError("coverage repair must provide both requested bounds")
            lower, upper = _datetime(requested_start), _datetime(requested_end)
            actions = [
                i
                for i in actions
                if _datetime(i["window_start"]) >= lower and _datetime(i["window_end"]) <= upper
            ]
        actions = actions[:limit]
        if any(i["action"] == "unrecoverable" for i in actions):
            raise ValueError("coverage repair plan contains unrecoverable spatial gaps")

        # A retry can reuse any already-published complete revision. Indexed
        # evidence, rather than timestamp/count, establishes completion.
        def retry_key(source_version, product, selection):
            lower = _datetime(selection["window_start"])
            options = {
                key: value
                for key, value in selection.get("options", {}).items()
                if key != "aoi_bounds"
            }
            if (
                self.config.source_id == "gsmap"
                and options.get("value_kind") == "preceding_hour_sum"
            ):
                options["value_kind"] = "rate"
            return (
                str(source_version),
                str(product),
                str(selection["stream_id"]),
                _datetime(selection["window_start"]),
                _datetime(selection["window_end"]),
                tuple(selection["variables"]),
                selection.get("source_cycle_id", lower.strftime("%Y%m%dT%H%MZ")),
                json.dumps(options, sort_keys=True, separators=(",", ":")),
            )

        requested_keys = {
            retry_key(item["source_version"], item["product"], item) for item in actions
        }
        accepted_scopes = {
            grid.scope_id,
            *payload.get("scope_migration", {}).get("accepted_legacy_scope_ids", ()),
        }
        existing = []
        worklist = payload.get("execution_mode") == "worklist_v1" or bool(payload.get("worklist_v1"))
        inventory_snapshot = None
        if actions:
            if worklist:
                candidate_ids = tuple(sorted({
                    *payload.get("candidate_object_ids", ()),
                    *payload.get("output_object_ids", ()),
                    *(str(item["object_id"]) for item in actions),
                }))
                valid_times = tuple(sorted({
                    representation
                    for item in actions
                    for representation in (
                        _datetime(item["window_start"]).strftime("%Y-%m-%dT%H:%M:%SZ"),
                        _datetime(item["window_start"]).isoformat(),
                    )
                }))
                lookup_options = {"object_ids": candidate_ids, "valid_times": valid_times}
                inventory_table = getattr(self.inventory, "table", None)
                if inventory_table is not None:
                    inventory_table.refresh()
                    snapshot = inventory_table.current_snapshot()
                    inventory_snapshot = None if snapshot is None else int(snapshot.snapshot_id)
                    lookup_options["snapshot_id"] = inventory_snapshot
                available = self.inventory.available_objects(self.config.source_id, **lookup_options)
            else:
                available = self.inventory.available_objects(self.config.source_id)
            for row in available:
                if row.source_type != "dynamic":
                    continue
                try:
                    selection = json.loads(row.selection_json)
                    key = retry_key(row.source_version, row.product, selection)
                except (ValueError, KeyError, TypeError):
                    continue
                if (
                    key in requested_keys
                    and selection.get("spatial_scope_id") in accepted_scopes
                    and selection.get("source_grid_version", grid.source_grid_version)
                    == grid.source_grid_version
                ):
                    existing.append(row)
        existing = tuple(existing)
        evidence_ids = tuple(row.object_id for row in existing)
        if worklist:
            with self.repair_discovery_session(discover_inventory=False) as proof_snapshots:
                evidence, _ = self._coverage_evidence(evidence_ids)
                published = self._published_coverage_objects(evidence_ids)
            proof_snapshots["meta.source_objects"] = inventory_snapshot
        else:
            evidence, proof_snapshots = self._coverage_evidence(evidence_ids)
            published = self._published_coverage_objects(evidence_ids)
        missing = []
        reparse = []
        confirmed = set()
        for item in actions:
            item_key = retry_key(item["source_version"], item["product"], item)
            matching_existing = tuple(
                row
                for row in existing
                if retry_key(row.source_version, row.product, json.loads(row.selection_json))
                == item_key
            )
            current = plan_coverage_repairs(
                matching_existing,
                evidence,
                grid,
                start=_datetime(item["window_start"]),
                end=_datetime(item["window_end"]),
                limit=1,
                published_object_ids=published,
                legacy_scope_ids=payload.get("scope_migration", {}).get(
                    "accepted_legacy_scope_ids", ()
                ),
            )
            if any(
                i.action == "skip_complete" and i.stream_id == item["stream_id"] for i in current
            ):
                confirmed.update(
                    str(i.object_id) for i in current
                    if i.action == "skip_complete" and i.stream_id == item["stream_id"]
                )
                continue
            reusable = next(
                (
                    candidate
                    for candidate in current
                    if candidate.action == "reparse_raw"
                    and candidate.stream_id == item["stream_id"]
                    and candidate.product == item["product"]
                    and candidate.source_version == item["source_version"]
                    and candidate.variables == tuple(item["variables"])
                ),
                None,
            )
            if reusable is not None:
                reparse.append(str(reusable.object_id))
                continue
            if item["action"] == "reparse_raw":
                reparse.append(str(item["object_id"]))
                continue
            stream = self.stream(str(item["stream_id"]))
            planned = plan_expected_objects(
                source_id=self.config.source_id,
                source_version=self.config.source_version,
                spatial_scope_id=grid.scope_id,
                stream=stream,
                start=_datetime(item["window_start"]),
                end=_datetime(item["window_end"]),
                request_options=item["options"],
                source_grid_version=grid.source_grid_version,
                cell_indices=tuple(grid.cell_index_by_grid_id.values()),
            )
            if len(planned) != 1:
                raise ValueError("coverage repair item must identify one provider object")
            planned = planned[0].model_copy(
                update={
                    "repair_action": item["action"],
                    "repair_object_id": item["object_id"],
                    "repair_plan_checksum": document["checksum"],
                    "repair_evidence": item.get("cache_evidence", {}),
                }
            )
            missing.append(planned.model_dump(mode="json"))
        return {
            "mode": "coverage_repair",
            "spatial_scope_id": grid.scope_id,
            "repair_plan_checksum": document["checksum"],
            "repair_plan_uri": repair_plan_uri,
            "streams": [],
            "missing": missing,
            "repair_reparse_object_ids": reparse,
            "repair_object_ids": [str(i["object_id"]) for i in actions],
            "confirmed_object_ids": sorted(confirmed),
            "input_snapshots": proof_snapshots,
        }

    def _register_source_metadata(self) -> int | None:
        key = {"source_id": self.config.source_id, "source_version": self.config.source_version}
        products = {stream.product for stream in self.config.streams}
        row = {
            **key,
            "provider": self.config.provider,
            "dataset": ",".join(sorted(products)),
            "license_uri": self.config.license_uri,
            "coverage_ref": str(self.config.aoi_path),
            "refresh_sla_minutes": min(stream.step_minutes for stream in self.config.streams),
            "valid_from": min(stream.start_at for stream in self.config.streams),
            "valid_to": None,
        }
        gsmap_cadence = {"gauge_standard_v8": 60, "gauge_now_v8": 30}
        if (
            (row["source_id"], row["source_version"], row["provider"]) == ("gsmap", "v8", "gsmap")
            and products <= gsmap_cadence.keys()
        ):
            # Both products share this source key. Use the original Standard
            # registration on new installs, independent of either DAG's dates.
            registry_defaults = {
                "dataset": "gauge_standard_v8",
                "refresh_sla_minutes": 60,
                "valid_from": datetime(2020, 1, 1, tzinfo=UTC),
            }
            row.update(registry_defaults)
            existing = self.table_store.get_meta_row(("meta", "source_registry"), key)
            if existing is not None:
                legacy_cadence = gsmap_cadence.get(existing["dataset"])
                if (
                    legacy_cadence is not None
                    and existing["refresh_sla_minutes"] == legacy_cadence
                    and {**existing, **registry_defaults} == row
                ):
                    # Retain whichever product registered the shared key first.
                    return None
        return self.meta.register_source(row)

    def register_meta(self) -> dict[str, int]:
        source = self._register_source_metadata()
        dataset = self.meta.register_dataset(
            {
                "dataset_id": "flood_lakehouse.bronze.weather_raster_slice",
                "contract_version": "2.0",
                "layer": "bronze",
                "description": "AOI-scoped dynamic weather raster slices",
                "owner": "flashflood-data",
                "source_id": None,
                "schema_ref": "docs/schema_contract/data.md#bronzeweather_raster_slice",
                "data_classification": "public",
                "license_id": None,
                "retention_policy_ref": "retain-source-revisions",
                "freshness_sla_minutes": 60,
                "quality_policy_id": "weather-bronze-v1",
                "access_policy_ref": "project-read",
                "valid_from": datetime(2026, 1, 1, tzinfo=UTC),
                "valid_to": None,
            }
        )
        return {"source_snapshot": source or 0, "dataset_snapshot": dataset or 0}

    def cursor_document(self, spatial_scope_id: str) -> dict[str, object]:
        return {
            stream.stream_id: (
                None
                if (
                    watermark := self.watermarks.load(
                        self.config.source_id,
                        stream.product,
                        stream.stream_id,
                        spatial_scope_id,
                    )
                )
                is None
                else watermark.model_dump(mode="json")
            )
            for stream in self.config.streams
        }

    def safe_end_document(self, now: datetime | None = None) -> dict[str, str]:
        current = datetime.now(UTC) if now is None else now
        if self.config.provider == "gfs_surface":
            # Forecast availability is measured from cycle start, while the planner
            # consumes complete six-hour cycle anchors.
            current += timedelta(hours=6)
        return {
            stream.stream_id: provider_safe_end(current, stream).isoformat()
            for stream in self.config.streams
        }

    def list_live_now(self):
        return self.provider("gauge_now").list_now_windows()

    def plan_live_document(
        self, grid: GridRegistration, *, now: datetime, limit: int | None, now_observation=None,
    ):
        def inventory(valid_times):
            return self.inventory.available_objects(
                self.config.source_id,
                valid_times=[value.strftime("%Y-%m-%dT%H:%M:%SZ") for value in valid_times],
            )

        resources = {}
        if self.config.provider == "gsmap":
            provider = self.provider("gauge_now")
            if now_observation:
                from flashflood_data.pipelines.weather_ingest.gsmap_live import GsmapNowAsset
                from flashflood_data.pipelines.weather_ingest.models import WeatherWindow

                now = _datetime(now_observation["observed_at"])
                listing = tuple(
                    GsmapNowAsset(
                        WeatherWindow.model_validate(asset["window"]),
                        str(asset["filename"]), str(asset["url"]), asset["revision"],
                    )
                    for asset in now_observation["assets"]
                )
            else:
                listing = provider.list_now_windows()
            state = self.watermarks.load(
                self.config.source_id, self.config.streams[0].product,
                NOW_LIVE_CURSOR, grid.scope_id,
            )
            live_state = json.loads(state.detail_json) if state else {}
            archive_scan_end = live_state.get("archive_scan_end")
            resources.update(
                available=listing,
                now_cursor=None if state is None else state.cursor_time,
                archive_scan_end=_datetime(archive_scan_end) if archive_scan_end else None,
                archive_exists=provider.archive_available_for_recovery,
                validated_revisions=live_state.get("validated_revisions"),
            )
        elif self.config.provider == "ifs_openmeteo":
            provider = self.provider(IFS_LIVE_STREAM, grid)

            def cycle_lookup(known):
                return provider.discover_cycle(
                    now, known_cycle=known, metadata_url=os.getenv("IFS_METADATA_URL")
                    or "https://api.open-meteo.com/data/ecmwf_ifs/static/meta.json",
                )

            resources["cycle_lookup"] = cycle_lookup
        return plan_live_weather(
            self.config, grid, now=now, limit=limit, inventory=inventory,
            bounds=_aoi_bounds(self.root, self.config.aoi_path), **resources,
        )

    def publish_bronze_change(
        self, result: dict[str, object], *, store: WeatherChangeStore | None = None,
    ) -> list[str]:
        """Recover the exact accepted slice keys from the committed Bronze snapshot."""
        from pyiceberg.expressions import In

        if not result.get("object_ids") or not result.get("snapshot_id"):
            return []
        table = self.table_store.catalog.load_table(("bronze", "weather_raster_slice"))
        snapshot_id = int(result["snapshot_id"])
        require_snapshot(table, snapshot_id, "bronze.weather_raster_slice")
        snapshot = table.snapshot_by_id(snapshot_id)
        object_ids = tuple(map(str, result["object_ids"]))
        rows = table.scan(
            snapshot_id=snapshot_id, row_filter=In("object_id", object_ids),
            selected_fields=SLICE_EVIDENCE_FIELDS,
        ).to_arrow().to_pylist()
        observations = {}
        for item in self.inventory.available_objects(self.config.source_id, object_ids=object_ids):
            seen = json.loads(item.provider_metadata_json or "{}").get("provider_first_seen_at")
            if seen:
                observations[item.object_id] = _datetime(seen)
        for row in rows:
            row["available_at"] = observations.get(row["object_id"], row["available_at"])
        committed_at = datetime.fromtimestamp(snapshot.timestamp_ms / 1000, tz=UTC)
        changes = make_bronze_changes(result, rows, committed_at)
        if store is None:
            store = WeatherChangeStore(self.object_store)
        pending = []
        for change in changes:
            published = store.publish(change)
            if published is not None:
                pending.append(published)
                logging.getLogger(__name__).info(
                    "weather_bronze_change change_id=%s first_seen_at=%s bronze_committed_at=%s "
                    "window_count=%s",
                    published, change.first_seen_at, change.bronze_committed_at, len(change.groups),
                )
        return pending

    def plan_document(
        self,
        cursors: dict[str, object],
        safe_ends: dict[str, str],
        *,
        mode: str,
        requested_start: str = "",
        requested_end: str = "",
        requested_limit: str = "",
        spatial_scope_id: str,
        repair_plan_uri: str = "",
        grid_registration: GridRegistration | None = None,
        recheck_revisions: bool = False,
        include_existing_objects: bool = False,
    ) -> dict[str, object]:
        if mode == "coverage_repair":
            if self.config.provider == "gfs_surface":
                raise ValueError("GFS scope changes are handled by backfill with the current grid")
            return self._coverage_repair_plan(
                repair_plan_uri=repair_plan_uri,
                requested_limit=requested_limit,
                grid=grid_registration or self.read_source_grid(),
                requested_start=requested_start,
                requested_end=requested_end,
            )
        if mode not in {"catchup", "backfill"}:
            raise ValueError("weather mode must be catchup or backfill")
        if mode == "backfill" and (not requested_start or not requested_end):
            raise ValueError("weather backfill requires start and end")
        configured_limit = (
            self.config.backfill_max_objects_per_run
            if mode == "backfill" and self.config.backfill_max_objects_per_run is not None
            else self.config.max_objects_per_run
        )
        limit = int(requested_limit) if requested_limit else configured_limit
        if limit < 1:
            raise ValueError("weather object limit must be positive")
        bounds = _aoi_bounds(self.root, self.config.aoi_path)
        is_pdir_now = self.config.provider == "pdir_now"
        pdir_bounds: dict[str, tuple[datetime, datetime]] = {}
        if is_pdir_now:
            for stream in self.config.streams:
                end = _datetime(safe_ends[stream.stream_id])
                start = max(stream.start_at, end - timedelta(hours=24))
                if mode == "backfill":
                    requested = (_datetime(requested_start), _datetime(requested_end))
                    if any(t != t.replace(minute=0, second=0, microsecond=0) for t in requested):
                        raise ValueError("PDIR-Now backfill bounds must be on UTC clock hours")
                    archive_start = stream.archive_start_at or stream.start_at
                    start, end = max(archive_start, requested[0]), min(end, requested[1])
                pdir_bounds[stream.stream_id] = (start, end)
        stream_plans = []
        for stream in self.config.streams:
            watermark_doc = cursors.get(stream.stream_id)
            watermark = (
                None if watermark_doc is None else IngestWatermark.model_validate(watermark_doc)
            )
            safe_end = _datetime(safe_ends[stream.stream_id])
            if is_pdir_now:
                start, end = pdir_bounds[stream.stream_id]
            elif mode == "backfill":
                start = max(stream.archive_start_at or stream.start_at, _datetime(requested_start))
                end = min(safe_end, _datetime(requested_end))
                if self.config.provider == "gfs_surface" and any(
                    stamp.hour % 6 or stamp.minute or stamp.second or stamp.microsecond for stamp in (start, end)
                ):
                    raise ValueError("GFS backfill bounds must align to synoptic cycle hours")
            else:
                start = operational_start(stream, watermark)
                end = safe_end
                if self.config.provider == "gfs_surface" and watermark is None:
                    start = max(start, end - timedelta(hours=6))
            request_options = {**stream.options, "aoi_bounds": list(bounds)}
            planned = plan_expected_objects(
                source_id=self.config.source_id,
                source_version=self.config.source_version,
                spatial_scope_id=spatial_scope_id,
                stream=stream,
                start=start,
                end=end,
                request_options=request_options,
                source_grid_version=grid_registration.source_grid_version
                if grid_registration
                else None,
                cell_indices=tuple(grid_registration.cell_index_by_grid_id.values())
                if grid_registration
                else (),
                limit=limit if mode == "catchup" and not is_pdir_now else None,
            )
            stream_plans.append((stream, watermark, safe_end, planned))

        selection_fields = {"products": tuple(dict.fromkeys(s.product for s in self.config.streams))}
        if mode == "catchup" or is_pdir_now or include_existing_objects:
            selection_fields["valid_times"] = tuple(sorted({
                item.window.start.strftime("%Y-%m-%dT%H:%M:%SZ")
                for _, _, _, planned in stream_plans for item in planned
            }))
        available_rows = self.inventory.available_objects(self.config.source_id, **selection_fields)
        by_window = defaultdict(list)
        for row in available_rows:
            try:
                selection = json.loads(row.selection_json)
                key = (
                    str(selection["stream_id"]),
                    _datetime(selection["window_start"]),
                    _datetime(selection["window_end"]),
                )
            except (ValueError, TypeError, KeyError):
                continue
            by_window[key].append((row, selection))

        stream_documents: list[dict[str, object]] = []
        all_missing: list[dict[str, object]] = []
        pdir_object_ids: set[str] = set()
        existing_object_ids: set[str] = set()
        for stream, watermark, safe_end, planned in stream_plans:
            matching_rows = []
            for item in planned:
                for row, original_selection in by_window.get(
                    (item.stream_id, item.window.start, item.window.end), ()
                ):
                    selection = original_selection
                    if grid_registration is not None and "cell_indices" not in selection:
                        if (
                            selection.get("source_grid_version") != item.source_grid_version
                            or selection.get("spatial_scope_id") != item.spatial_scope_id
                        ):
                            continue
                        # Legacy manifests may need slice evidence. Keep only
                        # one candidate object's slices in memory at a time.
                        actual, _ = self._coverage_evidence((row.object_id,))
                        if not complete_slice_evidence(
                            actual,
                            set(item.cell_indices),
                            item.variables,
                            grid_registration.source_grid_version,
                            source_id=self.config.source_id,
                            window_start=item.window.start,
                            window_end=item.window.end,
                            options=item.options,
                            step_minutes=stream.step_minutes,
                        ):
                            continue
                        covered_cells = set(actual[0]["cell_indices"])
                        for entry in actual:
                            covered_cells.intersection_update(entry["cell_indices"])
                        selection = {**selection, "cell_indices": sorted(covered_cells)}
                    candidate = SimpleNamespace(
                        **{
                            name: getattr(row, name)
                            for name in ("source_type", "asset_id", "source_version", "product")
                        },
                        selection_json=json.dumps(selection),
                    )
                    if _matches_planned_object(candidate, item):
                        matching_rows.append((item.asset_id, row))
            existing = {asset_id for asset_id, _ in matching_rows}
            if include_existing_objects:
                existing_object_ids.update(str(row.object_id) for _, row in matching_rows)
            if is_pdir_now:
                expected = planned
                expected_existing = existing
                candidates = reversed(planned) if mode == "catchup" else iter(planned)
                missing = tuple(
                    item for item in candidates
                    if recheck_revisions or item.asset_id not in existing
                )[:limit]
                pdir_object_ids.update(str(row.object_id) for _, row in matching_rows)
            elif mode == "backfill":
                expected = tuple(item for item in planned if item.asset_id not in existing)[:limit]
                missing = expected
                expected_existing: set[str] = set()
            else:
                expected = planned
                expected_ids = {item.asset_id for item in expected}
                expected_existing = existing.intersection(expected_ids)
                recent_rows = [
                    (asset_id, row) for asset_id, row in matching_rows if asset_id in expected_ids
                ]
                recently_committed = {
                    asset_id
                    for asset_id, row in recent_rows
                    if watermark is not None and row.first_seen_at >= watermark.updated_at
                }
                overlap = operational_start(stream, watermark) if watermark else safe_end
                missing = select_missing_or_overlap(
                    expected,
                    existing_asset_ids=expected_existing,
                    overlap_start=overlap,
                    recently_committed_asset_ids=recently_committed,
                )
            all_missing.extend(item.model_dump(mode="json") for item in missing)
            stream_documents.append(
                {
                    "stream_id": stream.stream_id,
                    "product": stream.product,
                    "safe_end": safe_end.isoformat(),
                    "expected": [item.model_dump(mode="json") for item in expected],
                    "existing_asset_ids": sorted(expected_existing),
                }
            )
        return {
            "mode": mode,
            "spatial_scope_id": spatial_scope_id,
            "streams": stream_documents,
            "missing": all_missing,
            **({"existing_object_ids": sorted(existing_object_ids)} if include_existing_objects else {}),
            **({"pdir_object_ids": sorted(pdir_object_ids)} if is_pdir_now else {}),
        }

    def provider(self, stream_id: str, grid: GridRegistration | None = None):
        stream = self.stream(stream_id)
        if self.config.provider == "gsmap":
            return GsmapProvider(self.config, stream)
        if self.config.provider == "pdir_now":
            return PdirNowProvider(stream)
        if self.config.provider == "gfs_surface":
            return GfsSurfaceProvider(stream)
        bounds = _aoi_bounds(self.root, self.config.aoi_path)
        if self.config.provider == "era5_land":
            return Era5LandProvider(self.config, stream, aoi_bounds=bounds)
        if self.config.provider == "ifs_openmeteo":
            return IfsOpenMeteoProvider(self.config, stream, grid=grid or self.ensure_source_grid())
        raise ValueError(f"unsupported weather provider: {self.config.provider}")

    def fetch(
        self,
        planned: PlannedWeatherObject,
        run_id: str,
        *,
        grid: GridRegistration | None = None,
    ) -> FetchedWeatherObject:
        target = self.run_staging_dir(run_id) / "provider"
        provider = (
            self.provider(planned.stream_id)
            if grid is None
            else self.provider(planned.stream_id, grid)
        )
        return provider.fetch(planned, target)

    def fetch_many(
        self,
        planned: tuple[PlannedWeatherObject, ...],
        run_id: str,
        *,
        grid: GridRegistration | None = None,
    ):
        """Fetch one mapped batch while allowing providers to reuse connections."""
        if not planned:
            return iter(())
        if any(item.repair_action == "rescope_cached_provider" for item in planned):
            return (self._fetch_repair_item(item, run_id, grid) for item in planned)
        target = self.run_staging_dir(run_id) / "provider"
        provider = self.provider(planned[0].stream_id, grid)
        fetch_many = getattr(provider, "fetch_many", None)
        if callable(fetch_many):
            return iter(fetch_many(planned, target))
        return (provider.fetch(item, target) for item in planned)

    def _fetch_repair_item(self, planned, run_id, grid):
        if planned.repair_action != "rescope_cached_provider":
            return self.fetch(planned, run_id, grid=grid)
        evidence = planned.repair_evidence
        uri = urlsplit(str(evidence.get("uri", "")))
        if uri.scheme != "staging":
            raise ValueError("provider cache path must be staging-relative")
        relative = PurePosixPath(uri.netloc + uri.path)
        if relative.is_absolute() or any(part in {".", ".."} for part in relative.parts):
            raise ValueError("invalid provider cache path")
        staging = self.settings.staging_root.resolve()
        source = (staging / relative).resolve()
        if not source.is_relative_to(staging) or not source.is_file():
            raise ValueError("provider cache path is outside available staging")
        if (
            evidence.get("checksum_verified") is not True
            or evidence.get("coordinates_verified") is not True
        ):
            raise ValueError("provider cache lacks verified coverage evidence")
        if _checksum(source) != evidence.get("checksum") or source.stat().st_size != evidence.get(
            "size_bytes"
        ):
            raise ValueError("provider cache checksum changed after repair plan")
        # Copy original immutable provider bytes into this run before scoping;
        # cleanup never removes another run's recoverable provider cache.
        target = self.run_staging_dir(run_id) / "provider" / (planned.asset_id + source.suffix)
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, target)
        now = datetime.now(UTC)
        return FetchedWeatherObject(
            planned=planned,
            path=target,
            filename=target.name,
            media_type=self.stream(planned.stream_id).media_type,
            source_uri=str(evidence["uri"]),
            retrieved_at=now,
            available_at=now,
            provider_metadata={
                "reused_provider_cache": True,
                "repair_plan_checksum": planned.repair_plan_checksum,
            },
        )

    def stage_fetch_attempts(
        self,
        run_id: str,
        *,
        batch_index: int,
        attempt_no: int,
        rows: list[FetchAttemptRecord],
    ) -> Path:
        """Persist task-local attempt evidence without touching shared Iceberg state."""
        return FetchAttemptSpool(self.settings.staging_root).write_batch(
            self.pipeline_id,
            run_id,
            batch_index=batch_index,
            attempt_no=attempt_no,
            rows=rows,
        )

    def commit_fetch_attempts(self, run_id: str) -> dict[str, int]:
        """Commit all mapped fetch attempts once through the serialized writer task."""
        spool = FetchAttemptSpool(self.settings.staging_root)
        rows = spool.read_run(self.pipeline_id, run_id)
        if not rows:
            return {"attempt_rows": 0, "snapshot_id": 0}
        snapshot_id = self.meta.record_attempts([row.model_dump(mode="python") for row in rows])
        spool.cleanup_run(self.pipeline_id, run_id)
        return {"attempt_rows": len(rows), "snapshot_id": snapshot_id}

    def cleanup_run_staging(self, run_id: str) -> dict[str, object]:
        """Remove local provider, scoped, and audit files after the run is terminal."""
        run_dir = self.run_staging_dir(run_id)
        existed = run_dir.exists()
        shutil.rmtree(run_dir, ignore_errors=True)
        FetchAttemptSpool(self.settings.staging_root).cleanup_run(self.pipeline_id, run_id)
        return {"removed": existed, "run_token": run_dir.name}

    def scope_fetched(
        self,
        fetched: FetchedWeatherObject,
        grid: GridRegistration,
        *,
        run_id: str | None = None,
    ) -> ScopedWeatherObject:
        try:
            return scope_fetched_object(fetched, self.config, grid)
        except (EOFError, KeyError, TypeError, ValueError) as error:
            if run_id is None:
                raise
            checked_at = datetime.now(UTC)
            quality_policy = load_quality_policy(
                self.root / "config" / "quality" / "raw_landing.yaml"
            )
            asset_id = str(fetched.planned.asset_id)
            candidate_id = sha256(
                f"weather-landing-rejected:{self.config.source_id}:{asset_id}".encode()
            ).hexdigest()
            evaluation = QualityEvaluation.from_parts(
                accepted_rows=(),
                rejected_rows=(),
                findings=(
                    QualityFinding(
                        rule_id="object_readable",
                        rule_version="v1",
                        status="failed",
                        severity="fatal",
                        scope_key=asset_id,
                        observed_value={
                            "readable": False,
                            "error_type": type(error).__name__,
                        },
                        expected_value={"readable": True},
                        failed_row_count=1,
                    ),
                ),
                input_row_count=0,
            )
            catalog_name = str(getattr(self.settings, "polaris_catalog", "flood_lakehouse"))
            dataset_id = f"{catalog_name}.meta.source_objects"
            pipeline_run_id = sha256(
                f"raw_landing:{run_id}:{self.config.source_id}:{asset_id}".encode()
            ).hexdigest()
            self.meta.record_qualities(
                quality_rows(
                    evaluation,
                    QualityAuditContext(
                        pipeline_run_id=pipeline_run_id,
                        dataset_id=dataset_id,
                        check_phase="pre_publish",
                        checked_at=checked_at,
                    ),
                )
            )
            # Provider payloads live in run staging and are removed by the terminal
            # cleanup task. Keep structured evidence in Iceberg instead of storing
            # a dangling local URI or duplicating a potentially large payload.
            evidence_uri = None
            QuarantineRepository(self.table_store).reject_object(
                ObjectRejection(
                    pipeline_run_id=pipeline_run_id,
                    layer="raw",
                    target_dataset_id=dataset_id,
                    source_id=self.config.source_id,
                    object_id=candidate_id,
                    scope_key=asset_id,
                    quality_policy_id=quality_policy.policy_id,
                    rule_id="object_readable",
                    rule_version="v1",
                    reason_code="object_readable",
                    detail={"error_type": type(error).__name__},
                    evidence_uri=evidence_uri,
                    rejected_at=checked_at,
                )
            )
            self.meta.record_run(
                {
                    "pipeline_run_id": pipeline_run_id,
                    "orchestrator_run_id": run_id,
                    "job_name": f"raw_landing:{self.config.source_id}",
                    "code_git_sha": None,
                    "image_digest": None,
                    "config_hash": sha256(quality_policy.policy_id.encode()).hexdigest(),
                    "parameter_set_id": None,
                    "started_at": checked_at,
                    "finished_at": checked_at,
                    "published_at": None,
                    "status": "failed_data_quality",
                    "retry_count": 0,
                    "input_row_count": 1,
                    "output_row_count": 0,
                    "quality_result_json": '{"status":"blocked"}',
                    "metrics_json": json.dumps(
                        {"quality_policy_id": quality_policy.policy_id},
                        separators=(",", ":"),
                    ),
                    "error_code": "data_quality_block",
                }
            )
            raise DataQualityBlock(
                "weather provider payload failed pre-Raw validation",
                evaluation,
                evidence_uri=evidence_uri,
            ) from error

    def landing_service(self) -> WeatherLandingService:
        return WeatherLandingService(
            publisher=ObjectPublisher(self.object_store, self.settings.raw_bucket),
            inventory=self.inventory,
            meta=self.meta,
            lifecycle=ObjectLifecycleStore(self.table_store),
            retention_class=self.config.retention_class,
            license_id=self.config.license_id,
        )

    def advance(
        self,
        plan: dict[str, object],
        outcomes: list[dict[str, object]],
        *,
        run_id: str,
    ) -> dict[str, object]:
        pdir = {}
        if self.config.provider == "pdir_now":
            pdir = {"pdir_object_ids": list(dict.fromkeys((
                *plan.get("pdir_object_ids", ()),
                *(str(outcome["object_id"]) for outcome in outcomes if outcome.get("object_id")),
            )))}
        if plan["mode"] in {"live", "ingest_manifest"}:
            progress = plan.get("now_progress")
            if progress is not None:
                objects_by_asset = {
                    row["asset_id"]: row["object_id"] for row in outcomes if row.get("object_id")
                }
                progress = {
                    **progress, "objects_by_end": {
                        **progress["objects_by_end"],
                        **{
                            _datetime(item["window"]["end"]).isoformat():
                            objects_by_asset[item["asset_id"]]
                            for item in plan["missing"] if item["asset_id"] in objects_by_asset
                        },
                    },
                    "spatial_scope_id": plan["spatial_scope_id"],
                    "weather_run_id": run_id,
                    "checked_revisions": {
                        _datetime(item["window"]["end"]).isoformat():
                        item["options"]["provider_listing_revision"]
                        for item in plan["missing"]
                        if item["asset_id"] in objects_by_asset
                        and item["options"].get("provider_listing_revision")
                    },
                }
            return {
                "mode": plan["mode"], "watermarks_updated": 0, "now_progress": progress,
                "live_object_ids": list(dict.fromkeys((
                    *plan["existing_object_ids"],
                    *(str(outcome["object_id"]) for outcome in outcomes if outcome.get("object_id")),
                ))),
            }
        if plan["mode"] in {"backfill", "coverage_repair"}:
            return {
                "mode": plan["mode"],
                "watermarks_updated": 0,
                "repair_plan_checksum": plan.get("repair_plan_checksum"),
                "repair_object_ids": list(
                    dict.fromkeys(
                        [
                            *plan.get("repair_reparse_object_ids", []),
                            *(
                                str(outcome["object_id"])
                                for outcome in outcomes
                                if outcome.get("object_id")
                            ),
                        ]
                    )
                ),
                **pdir,
            }
        statuses = {str(outcome["asset_id"]): str(outcome["status"]) for outcome in outcomes}
        updates = 0
        cursors: dict[str, str] = {}
        for document in plan["streams"]:
            expected = tuple(
                PlannedWeatherObject.model_validate(item) for item in document["expected"]
            )
            existing = set(document["existing_asset_ids"])
            local_statuses = {
                item.asset_id: statuses.get(
                    item.asset_id, "available" if item.asset_id in existing else "missing"
                )
                for item in expected
            }
            if pdir:
                local_statuses = {
                    item_id: "available" if item_id in existing or status == "available" else "missing"
                    for item_id, status in local_statuses.items()
                }
            cursor = advance_contiguous_cursor(expected, local_statuses)
            if pdir and cursor is None and expected:
                cursor = expected[0].window.start
            if cursor is None:
                continue
            status = "ready" if not expected or cursor == expected[-1].window.end else "gap"
            self.watermarks.save(
                IngestWatermark(
                    source_id=self.config.source_id,
                    product=str(document["product"]),
                    stream_id=str(document["stream_id"]),
                    spatial_scope_id=str(plan["spatial_scope_id"]),
                    cursor_time=cursor,
                    last_safe_end=_datetime(document["safe_end"]),
                    last_run_id=run_id,
                    status=status,
                    updated_at=datetime.now(UTC),
                    detail_json=json.dumps({"tracked_from": expected[0].window.start.isoformat()})
                    if pdir and expected else "{}",
                )
            )
            updates += 1
            cursors[str(document["stream_id"])] = cursor.isoformat()
        return {"mode": "catchup", "watermarks_updated": updates, "cursors": cursors, **pdir}

    def confirm_live_now(self, progress, *, run_id: str) -> dict[str, object]:
        candidate_ids = tuple(dict.fromkeys(progress["objects_by_end"].values()))
        published = self.bronze_service().published_object_ids(
            candidate_ids, self.config.parser_version,
        )
        cursor = advance_now_cursor(progress, published)
        safe_end = _datetime(progress["expected_end"])
        status = "ready" if cursor >= safe_end else "gap"
        validated_revisions = {
            **progress["validated_revisions"],
            **{
                end: revision for end, revision in progress["checked_revisions"].items()
                if progress["objects_by_end"].get(end) in published
            },
        }
        self.watermarks.save(IngestWatermark(
            source_id=self.config.source_id,
            product=self.config.streams[0].product,
            stream_id=NOW_LIVE_CURSOR,
            spatial_scope_id=str(progress["spatial_scope_id"]),
            cursor_time=cursor,
            last_safe_end=safe_end,
            last_run_id=run_id,
            status=status,
            updated_at=datetime.now(UTC),
            detail_json=json.dumps({
                "archive_scan_end": progress.get("archive_scan_end"),
                "validated_revisions": validated_revisions,
            }),
        ))
        return {"status": status, "cursor": cursor.isoformat(), "expected_end": safe_end.isoformat()}

    def bronze_service(self) -> WeatherBronzeService:
        quality_policy = load_quality_policy(
            self.root / "config" / "quality" / "bronze_weather.yaml"
        )
        return WeatherBronzeService(
            inventory=self.inventory,
            object_store=self.object_store,
            writer=self.table_store,
            meta=self.meta,
            lifecycle=ObjectLifecycleStore(self.table_store),
            raw_bucket=self.settings.raw_bucket,
            staging_root=self.settings.staging_root,
            catalog_name=self.settings.polaris_catalog,
            quality_policy=quality_policy,
            quarantine=QuarantineRepository(self.table_store),
        )

    def expire_transient_raw(self, now: datetime | None = None) -> dict[str, object]:
        """Delete only lifecycle-approved Raw payloads and confirm their absence."""
        if self.config.retention_class == "durable":
            return {"eligible": 0, "expired": [], "failed": {}}
        checked_at = datetime.now(UTC) if now is None else now.astimezone(UTC)
        lifecycle = ObjectLifecycleStore(self.table_store)
        candidates = lifecycle.expiry_candidates(checked_at)
        available = {
            row.object_id: row
            for row in self.inventory.available_objects(
                self.config.source_id, object_ids=candidates,
            )
        }
        eligible = lifecycle.mark_eligible(tuple(available), checked_at)
        outcomes: dict[str, str | None] = {}
        for object_id in eligible:
            row = available[object_id]
            try:
                uri = urlsplit(row.object_uri)
                path = PurePosixPath(uri.path.lstrip("/"))
                if (
                    uri.scheme != "s3"
                    or uri.netloc != self.settings.raw_bucket
                    or not path.parts
                    or any(part in {".", ".."} for part in path.parts)
                ):
                    raise ValueError("lifecycle object URI is outside the Raw bucket")
                key = f"{self.settings.raw_bucket}/{path}"
                self.object_store.delete(key)
                if self.object_store.exists(key):
                    raise RuntimeError("object store still reports payload after delete")
                outcomes[object_id] = None
            except Exception as error:  # noqa: BLE001 - cleanup is best effort per object
                outcomes[object_id] = type(error).__name__
        try:
            lifecycle.record_expiry_results(outcomes, checked_at)
        except Exception:
            # A later run can verify the same keys again if the result was not committed.
            logging.getLogger(__name__).exception(
                "Failed to save Raw expiry results for %s", self.config.source_id,
            )
            outcomes = dict.fromkeys(outcomes, "LifecycleStateWriteError")
        return {
            "eligible": len(eligible),
            "expired": sorted(object_id for object_id, reason in outcomes.items() if reason is None),
            "failed": {object_id: reason for object_id, reason in outcomes.items() if reason is not None},
        }


class _ReadOnlyInventory(SourceObjectInventory):
    def __init__(self, catalog):
        self.catalog = catalog
        self.table_identifier = ("meta", "source_objects")
        self.table = catalog.load_table(self.table_identifier)


def build_weather_runtime(
    config_path: Path, root: Path | None = None, *, read_only: bool = False
) -> WeatherRuntime:
    # Airflow's local executor shares its memory budget between mapped tasks.
    os.environ.setdefault("PYICEBERG_MAX_WORKERS", "4")
    paths = ProjectPaths.discover(root)
    settings = LakehouseSettings(_env_file=paths.root / ".env", project_root=paths.root)
    catalog = load_polaris_catalog(settings)
    store = IcebergTableStore(catalog)
    return WeatherRuntime(
        root=paths.root,
        config_path=Path(config_path),
        config=load_weather_config(config_path),
        settings=settings,
        inventory=(_ReadOnlyInventory(catalog) if read_only else SourceObjectInventory(catalog)),
        table_store=store,
        meta=MetaRecorder(store),
        object_store=PyArrowS3ObjectStore.from_settings(settings),
    )
