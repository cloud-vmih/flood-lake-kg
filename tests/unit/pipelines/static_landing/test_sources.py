import json
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace

import geopandas as gpd
import httpx
import pytest
from shapely.geometry import box

from flashflood_data.catalog import AssetCatalog, sha256_file
from flashflood_data.catalog.models import (
    AssetKind,
    AssetRecord,
    AssetStatus,
    RemoteAsset,
    SourceSpec,
    ValidationResult,
)
from flashflood_data.core.config import EnvironmentSettings, StudyAreaConfig
from flashflood_data.core.paths import ProjectPaths
from flashflood_data.pipelines.static_landing.acquisition import (
    AmbiguousSourceSelection,
    MissingSourceAssets,
    acquire_validated_assets,
    prepare_source_objects,
)
from flashflood_data.pipelines.static_landing.adapters.base import SourceContext
from flashflood_data.pipelines.static_landing.config import LandingSourcePolicy
from flashflood_data.shared.quality import DataQualityBlock
from flashflood_data.shared.storage_budget import StorageBudget
from flashflood_data.storage.http import HttpFetcher, PayloadMismatch

NOW = datetime(2026, 9, 16, tzinfo=UTC)


def test_acquisition_classifies_download_checksum_mismatch_as_data_quality(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    paths = ProjectPaths.discover(tmp_path)
    paths.ensure_output_dirs()
    catalog = AssetCatalog(paths)
    remote = RemoteAsset(
        asset_id="bad-checksum",
        source_id="hydrobasins_v1c",
        source_version="1c",
        uri="https://example.invalid/source.zip",
        target_relative_path=Path("raw/source.zip"),
        media_type="application/zip",
        license_id="fixture",
        expected_checksum="0" * 64,
    )

    class Adapter:
        def resolve(self, context, available):
            return [remote]

        def validate_raw(self, path):
            raise AssertionError("checksum mismatch must fail before adapter validation")

    class Fetcher:
        def fetch(self, remote, run_id):
            raise PayloadMismatch("checksum_mismatch: bad-checksum")

    monkeypatch.setattr(
        "flashflood_data.pipelines.static_landing.acquisition.build_adapter",
        lambda spec: Adapter(),
    )
    context = SourceContext(
        paths=paths,
        catalog=catalog,
        study_area=StudyAreaConfig(),
        environment=EnvironmentSettings(_env_file=None),
        run_id="run-1",
    )
    policy = LandingSourcePolicy(source_id=remote.source_id, mode="individual")
    spec = SourceSpec(
        source_id=remote.source_id,
        adapter="fixture",
        version="1c",
        license_id="fixture",
    )

    with pytest.raises(DataQualityBlock) as caught:
        acquire_validated_assets(policy, spec, context, Fetcher())

    assert caught.value.evaluation.disposition == "block_object"
    assert caught.value.evaluation.findings[0].rule_id == "object_checksum"


def _record(
    path: Path,
    *,
    asset_id: str,
    source_id: str = "hydrobasins_v1c",
    version: str = "1c",
    status: AssetStatus = AssetStatus.VALIDATED,
    duplicate: str | None = None,
    metadata: dict[str, object] | None = None,
) -> AssetRecord:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.touch(exist_ok=True)
    return AssetRecord(
        asset_id=asset_id,
        source_id=source_id,
        source_version=version,
        kind=AssetKind.RAW,
        source_uri="https://example.invalid/source",
        storage_path=str(path),
        media_type="application/xml" if path.suffix == ".xml" else "image/tiff",
        size_bytes=path.stat().st_size,
        checksum=sha256_file(path),
        retrieved_at=NOW,
        license_id="fixture-license",
        pipeline_run_id="fixture-run",
        status=status,
        duplicate_of_asset_id=duplicate,
        metadata_json=json.dumps(metadata or {}),
    )


def _bundle_record(tmp_path: Path, **updates: object) -> AssetRecord:
    primary = tmp_path / "hybas_as_lev12_v1c.shp"
    primary.parent.mkdir(parents=True, exist_ok=True)
    members = []
    for suffix in (".shp", ".shx", ".dbf", ".prj", ".cpg"):
        member = primary.with_suffix(suffix)
        member.write_bytes(suffix.encode())
        members.append(member.as_posix())
    values = {
        "path": primary,
        "asset_id": "hydro-l12",
        "metadata": {"bundle_members": members},
    }
    values.update(updates)
    return _record(**values)


def test_l12_policy_selects_complete_validated_bundle(tmp_path: Path) -> None:
    policy = LandingSourcePolicy(
        source_id="hydrobasins_v1c",
        mode="shapefile_bundle",
        filename_contains="hybas_as_lev12_v1c.shp",
        output_name="hydrobasins_l12.zip",
        selection={"basin_level": 12},
    )

    prepared = prepare_source_objects(
        policy, (_bundle_record(tmp_path),), staging_root=tmp_path / "staging", run_id="run-1"
    )

    assert [item.filename for item in prepared] == ["hydrobasins_l12.zip"]
    assert {Path(member.name).suffix for member in prepared[0].members} >= {
        ".shp",
        ".shx",
        ".dbf",
        ".prj",
    }


def test_bundle_selection_rejects_duplicate_and_non_validated_records(tmp_path: Path) -> None:
    policy = LandingSourcePolicy(
        source_id="hydrobasins_v1c",
        mode="shapefile_bundle",
        filename_contains="hybas_as_lev12_v1c.shp",
        output_name="hydrobasins_l12.zip",
    )
    duplicate = _bundle_record(tmp_path / "duplicate", duplicate="canonical")
    failed = _bundle_record(tmp_path / "failed", asset_id="failed", status=AssetStatus.FAILED)

    with pytest.raises(MissingSourceAssets):
        prepare_source_objects(
            policy, (duplicate, failed), staging_root=tmp_path / "staging", run_id="run-1"
        )


def test_bundle_selection_rejects_multiple_canonical_records(tmp_path: Path) -> None:
    policy = LandingSourcePolicy(
        source_id="hydrobasins_v1c",
        mode="shapefile_bundle",
        filename_contains="hybas_as_lev12_v1c.shp",
        output_name="hydrobasins_l12.zip",
    )
    with pytest.raises(AmbiguousSourceSelection):
        prepare_source_objects(
            policy,
            (_bundle_record(tmp_path / "a"), _bundle_record(tmp_path / "b", asset_id="b")),
            staging_root=tmp_path / "staging",
            run_id="run-1",
        )


def test_hydro_subset_bundle_records_scope_and_source_provenance(tmp_path: Path) -> None:
    paths = ProjectPaths.discover(tmp_path)
    paths.ensure_output_dirs()
    source = paths.dataset / "hybas_as_lev01-12_v1c" / "hybas_as_lev12_v1c.shp"
    source.parent.mkdir(parents=True)
    gpd.GeoDataFrame(
        {"HYBAS_ID": [102, 101, 999], "NEXT_DOWN": [101, 0, 0]},
        geometry=[
            box(103.1, 20.0, 103.2, 20.1),
            box(103.0, 20.0, 103.1, 20.1),
            box(110.0, 20.0, 110.1, 20.1),
        ],
        crs="EPSG:4326",
    ).to_file(source)
    members = sorted(path for path in source.parent.glob(f"{source.stem}.*") if path.is_file())
    aoi_path = paths.harmonized / "aoi" / "vietnam_hydrological_aoi.geoparquet"
    aoi_path.parent.mkdir(parents=True)
    from flashflood_data.pipelines.study_area.aoi import StudyAreas, write_study_areas

    geometry = box(103.0, 20.0, 103.2, 20.2)
    write_study_areas(StudyAreas(*(geometry,) * 6), aoi_path.parent)
    record = _record(
        source,
        asset_id="hydro-l12",
        metadata={"bundle_members": [path.as_posix() for path in members]},
    )
    policy = LandingSourcePolicy(
        source_id="hydrobasins_v1c",
        mode="hydro_subset_bundle",
        filename_contains=source.name,
        output_name="hydrobasins_l12_vietnam_h1.zip",
        selection={"basin_level": 12},
    )

    prepared = prepare_source_objects(
        policy,
        (record,),
        staging_root=paths.dataset / "_staging",
        run_id="run-1",
        paths=paths,
    )

    assert len(prepared) == 1
    item = prepared[0]
    assert item.filename == "hydrobasins_l12_vietnam_h1.zip"
    assert item.selection["spatial_scope_id"].startswith("vietnam-l12-h1-")
    assert item.selection["source_feature_count"] == 3
    assert item.selection["selected_feature_count"] == 2
    assert item.selection["selection_version"] == "vietnam-l12-h1-v2-coverage"
    assert item.source_archive_checksum == record.checksum
    assert len(str(item.selection["selected_hybas_ids_checksum"])) == 64
    from flashflood_data.pipelines.static_landing.pipeline import StaticSourceLandingService

    # Selection evidence is used in immutable object keys, so it must remain
    # serializable by the actual publisher, including after a scope repair.
    assert StaticSourceLandingService._object_key(item).endswith(item.filename)


@pytest.mark.parametrize("source_id", ["worldpop_vnm_2025", "cop_dem_glo30_2024_1"])
def test_acquisition_rejects_pending_aoi_bundle_before_provider_resolution(tmp_path, source_id):
    from flashflood_data.pipelines.static_landing.acquisition import SourcePreconditionError

    paths = ProjectPaths.discover(tmp_path)
    aoi_dir = paths.harmonized / "aoi"
    aoi_dir.mkdir(parents=True)
    (aoi_dir / ".aoi_bundle_pending.json").write_text("{}")
    context = SourceContext(
        paths=paths,
        catalog=object(),
        study_area=StudyAreaConfig(),
        environment=EnvironmentSettings(_env_file=None),
        run_id="fixture",
    )
    policy = LandingSourcePolicy(source_id=source_id, mode="individual")
    spec = SourceSpec(source_id=source_id, adapter="unused", version="1", license_id="fixture")
    with pytest.raises(SourcePreconditionError, match="aoi_bundle_invalid"):
        acquire_validated_assets(policy, spec, context, object())


def test_soilgrids_selects_exact_canonical_scope(tmp_path: Path) -> None:
    properties = ("clay", "sand", "silt", "bdod", "cfvo", "soc", "wv0033", "wv1500")
    depths = ("0-5cm", "5-15cm", "15-30cm")
    statistics = ("mean", "Q0.05", "Q0.5", "Q0.95")
    records = []
    for property_id in properties:
        records.append(
            _record(
                tmp_path / property_id / "capabilities.xml",
                asset_id=f"soilgrids-2-0-{property_id}-capabilities",
                source_id="soilgrids_2_0",
                version="2.0",
            )
        )
        for depth in depths:
            for statistic in statistics:
                records.append(
                    _record(
                        tmp_path / property_id / depth / f"{statistic}.tif",
                        asset_id=f"soilgrids-2-0-{property_id}-{depth}-{statistic}",
                        source_id="soilgrids_2_0",
                        version="2.0",
                    )
                )
    policy = LandingSourcePolicy(
        source_id="soilgrids_2_0",
        mode="individual",
        settings_override={
            "properties": properties,
            "depths": depths,
            "statistics": statistics,
        },
    )

    prepared = prepare_source_objects(
        policy, records, staging_root=tmp_path / "staging", run_id="run-1"
    )

    assert len(prepared) == 104
    assert sum(item.path.suffix == ".tif" for item in prepared) == 96


def test_soilgrids_reports_complete_missing_set(tmp_path: Path) -> None:
    policy = LandingSourcePolicy(
        source_id="soilgrids_2_0",
        mode="individual",
        settings_override={
            "properties": ("clay",),
            "depths": ("0-5cm",),
            "statistics": ("mean", "Q0.05"),
        },
    )
    capability = _record(
        tmp_path / "clay" / "capabilities.xml",
        asset_id="soilgrids-2-0-clay-capabilities",
        source_id="soilgrids_2_0",
        version="2.0",
    )

    with pytest.raises(MissingSourceAssets) as error:
        prepare_source_objects(
            policy, (capability,), staging_root=tmp_path / "staging", run_id="run-1"
        )

    assert "clay/0-5cm/mean.tif" in str(error.value)
    assert "clay/0-5cm/Q0.05.tif" in str(error.value)


def test_soilgrids_accepts_versioned_raw_identity(tmp_path: Path) -> None:
    policy = LandingSourcePolicy(
        source_id="soilgrids_2_0",
        mode="individual",
        settings_override={"properties": ("clay",), "depths": ("0-5cm",), "statistics": ("mean",)},
    )
    capability = _record(
        tmp_path / "clay" / "capabilities.xml",
        asset_id="soilgrids-2-0-clay-capabilities",
        source_id="soilgrids_2_0",
        version="2.0",
    )
    versioned = _record(
        tmp_path / "clay" / "0-5cm" / "mean--abc123.tif",
        asset_id="soilgrids-2-0-clay-0-5cm-mean--abc123",
        source_id="soilgrids_2_0",
        version="2.0",
    )
    prepared = prepare_source_objects(
        policy, (capability, versioned), staging_root=tmp_path / "staging", run_id="run-1"
    )
    assert {item.asset_id for item in prepared} == {capability.asset_id, versioned.asset_id}


def test_soilgrids_acquisition_returns_only_selected_raw_version(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    paths = ProjectPaths.discover(tmp_path)
    paths.ensure_output_dirs()
    aoi_dir = paths.harmonized / "aoi"
    aoi_dir.mkdir(parents=True)
    gpd.GeoDataFrame(geometry=[box(104, 20, 105, 21)], crs="EPSG:4326").to_parquet(
        aoi_dir / "environmental_aoi.geoparquet", index=False
    )
    catalog = AssetCatalog(paths)
    records = [
        _record(
            paths.raw / "soilgrids" / "2.0" / "clay" / "capabilities.xml",
            asset_id="soilgrids-2-0-clay-capabilities",
            source_id="soilgrids_2_0",
            version="2.0",
        ),
        _record(
            paths.raw / "soilgrids" / "2.0" / "clay" / "0-5cm" / "mean.tif",
            asset_id="soilgrids-2-0-clay-0-5cm-mean",
            source_id="soilgrids_2_0",
            version="2.0",
        ),
        _record(
            paths.raw / "soilgrids" / "2.0" / "clay" / "0-5cm" / "mean--abc123.tif",
            asset_id="soilgrids-2-0-clay-0-5cm-mean--abc123",
            source_id="soilgrids_2_0",
            version="2.0",
        ),
    ]
    for record in records:
        catalog.upsert(record)
    chosen = records[-1]
    remote = RemoteAsset(
        asset_id=chosen.asset_id,
        source_id=chosen.source_id,
        source_version=chosen.source_version,
        uri=chosen.source_uri,
        target_relative_path=Path(chosen.storage_path).relative_to(paths.dataset),
        media_type=chosen.media_type,
        license_id=chosen.license_id,
    )
    monkeypatch.setattr(
        "flashflood_data.pipelines.static_landing.acquisition.build_adapter",
        lambda spec: SimpleNamespace(resolve=lambda context, available: [remote]),
    )
    context = SourceContext(
        paths=paths,
        catalog=catalog,
        study_area=StudyAreaConfig(),
        environment=EnvironmentSettings(_env_file=None),
        run_id="run-1",
    )
    policy = LandingSourcePolicy(source_id="soilgrids_2_0", mode="individual")
    spec = SourceSpec(
        source_id="soilgrids_2_0", adapter="soilgrids", version="2.0", license_id="fixture-license"
    )
    fetcher = SimpleNamespace(fetch=lambda remote, run_id: pytest.fail("unexpected download"))

    selected = acquire_validated_assets(policy, spec, context, fetcher)

    assert {record.asset_id for record in selected} == {records[0].asset_id, chosen.asset_id}


def test_adapter_only_receives_catalog_records_with_verified_local_content(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    paths = ProjectPaths.discover(tmp_path)
    paths.ensure_output_dirs()
    catalog = AssetCatalog(paths)
    missing_path = paths.raw / "osm" / "vietnam.osm.pbf.md5"
    missing = _record(
        missing_path,
        asset_id="osm-md5",
        source_id="geofabrik_vietnam_snapshot",
        version="20260925",
    )
    catalog.upsert(missing)
    missing_path.unlink()
    observed: list[tuple[AssetRecord, ...]] = []

    class Adapter:
        def resolve(self, context, available):
            observed.append(tuple(available))
            return []

    monkeypatch.setattr(
        "flashflood_data.pipelines.static_landing.acquisition.build_adapter",
        lambda spec: Adapter(),
    )
    context = SourceContext(
        paths=paths,
        catalog=catalog,
        study_area=StudyAreaConfig(),
        environment=EnvironmentSettings(_env_file=None),
        run_id="run-1",
    )
    policy = LandingSourcePolicy(source_id="geofabrik_vietnam_snapshot", mode="individual")
    spec = SourceSpec(
        source_id=policy.source_id,
        adapter="geofabrik_osm",
        version="20260925",
        license_id="fixture-license",
    )

    selected = acquire_validated_assets(
        policy,
        spec,
        context,
        SimpleNamespace(fetch=lambda remote, run_id: pytest.fail("unexpected download")),
    )

    assert observed == [()]
    assert selected == ()


def test_acquisition_adopts_adapter_validated_expected_path_without_network(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    paths = ProjectPaths.discover(tmp_path)
    paths.ensure_output_dirs()
    catalog = AssetCatalog(paths)
    target = paths.raw / "osm" / "fixture.osm.pbf"
    target.parent.mkdir(parents=True)
    target.write_bytes(b"local-payload")
    remote = RemoteAsset(
        asset_id="fixture-local-pbf",
        source_id="geofabrik_vietnam_snapshot",
        source_version="snapshot",
        uri="https://example.invalid/vietnam.osm.pbf",
        target_relative_path=target.relative_to(paths.dataset),
        media_type="application/vnd.openstreetmap.data+pbf",
        license_id="ODbL-1.0",
        expected_size=target.stat().st_size,
    )

    class Adapter:
        def resolve(self, context, available):
            return [remote]

        def validate_raw(self, path):
            return ValidationResult(
                passed=path.read_bytes() == b"local-payload",
                checks={"fixture": True},
            )

    monkeypatch.setattr(
        "flashflood_data.pipelines.static_landing.acquisition.build_adapter",
        lambda spec: Adapter(),
    )

    def reject_network(request: httpx.Request) -> httpx.Response:
        raise AssertionError(f"unexpected network request: {request.url}")

    fetcher = HttpFetcher(
        paths,
        catalog,
        StorageBudget(paths.dataset, soft_cap_bytes=2**30, minimum_free_bytes=0),
        client=httpx.Client(transport=httpx.MockTransport(reject_network)),
    )
    context = SourceContext(
        paths=paths,
        catalog=catalog,
        study_area=StudyAreaConfig(),
        environment=EnvironmentSettings(_env_file=None),
        run_id="run-adopt",
    )
    policy = LandingSourcePolicy(source_id="geofabrik_vietnam_snapshot", mode="individual")
    spec = SourceSpec(
        source_id=policy.source_id,
        adapter="geofabrik_osm",
        version="snapshot",
        license_id="ODbL-1.0",
    )

    selected = acquire_validated_assets(policy, spec, context, fetcher)

    assert selected[0].asset_id == remote.asset_id
    assert selected[0].status is AssetStatus.VALIDATED


def test_acquisition_verifies_each_unchanged_local_asset_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    paths = ProjectPaths.discover(tmp_path)
    paths.ensure_output_dirs()
    catalog = AssetCatalog(paths)
    record = _record(
        paths.raw / "osm" / "vietnam.osm.pbf",
        asset_id="osm-pbf",
        source_id="geofabrik_vietnam_snapshot",
        version="20260925",
    )
    catalog.upsert(record)
    remote = RemoteAsset(
        asset_id=record.asset_id,
        source_id=record.source_id,
        source_version=record.source_version,
        uri=record.source_uri,
        target_relative_path=Path(record.storage_path).relative_to(paths.dataset),
        media_type=record.media_type,
        license_id=record.license_id,
    )

    class Adapter:
        def resolve(self, context, available):
            return [remote]

    monkeypatch.setattr(
        "flashflood_data.pipelines.static_landing.acquisition.build_adapter",
        lambda spec: Adapter(),
    )
    real_verify = catalog.has_verified_content
    verification_count = 0

    def count_verification(candidate):
        nonlocal verification_count
        verification_count += 1
        return real_verify(candidate)

    monkeypatch.setattr(catalog, "has_verified_content", count_verification)
    context = SourceContext(
        paths=paths,
        catalog=catalog,
        study_area=StudyAreaConfig(),
        environment=EnvironmentSettings(_env_file=None),
        run_id="run-1",
    )
    policy = LandingSourcePolicy(source_id="geofabrik_vietnam_snapshot", mode="individual")
    spec = SourceSpec(
        source_id=policy.source_id,
        adapter="geofabrik_osm",
        version="20260925",
        license_id="fixture-license",
    )

    selected = acquire_validated_assets(
        policy,
        spec,
        context,
        SimpleNamespace(fetch=lambda remote, run_id: pytest.fail("unexpected download")),
    )

    assert selected == (record,)
    assert verification_count == 1
