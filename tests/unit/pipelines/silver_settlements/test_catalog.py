import json
from datetime import UTC, datetime
from pathlib import Path
from zipfile import ZipFile

import geopandas as gpd
import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog
from shapely import box, to_wkb
from shapely.geometry import Point

from flashflood_data.core.paths import ProjectPaths
from flashflood_data.pipelines.knowledge_graph.projection import project
from flashflood_data.pipelines.silver_road_access_points.reader import (
    catalog_settlement_points,
    latest_audited_build,
)
from flashflood_data.pipelines.silver_settlements.runtime import (
    BASINS,
    GEONAMES,
    OSM,
    TABLE,
    SettlementRuntime,
)
from flashflood_data.pipelines.silver_settlements.transform import (
    Boundaries,
    Place,
    assign_places,
    catalog_rows,
)
from flashflood_data.pipelines.static_bronze.geonames import parse_geonames
from flashflood_data.pipelines.static_bronze.quality import (
    default_static_quality_policy,
    evaluate_static_object,
)
from flashflood_data.pipelines.static_landing.adapters.registry import (
    build_adapter,
    load_source_specs,
)
from flashflood_data.shared.spark.models import PinnedSnapshot
from flashflood_data.storage.iceberg_schemas import table_schema

ROOT = Path(__file__).resolve().parents[4]
BASIN = "4121027490"
STAMP = datetime(2026, 12, 16, tzinfo=UTC)


def _geonames_line(identifier, name="Bản A", lat="21.05"):
    fields = [
        identifier,
        name,
        "Ban A",
        "",
        lat,
        "103.05",
        "P",
        "PPL",
        "VN",
        "",
        "32",
        "",
        "",
        "",
        "0",
        "",
        "",
        "Asia/Ho_Chi_Minh",
        "2025-05-05",
    ]
    return "\t".join(fields)


def test_landing_and_bronze_archive_contract(tmp_path):
    spec = load_source_specs(ROOT / "config/sources")["geonames_vnm"]
    adapter = build_adapter(spec)
    (remote,) = adapter.resolve(None, [])
    assert remote.target_relative_path == Path("raw/geonames/2026-12/VN.zip")
    assert remote.uri.endswith("/VN.zip")
    archive_path = tmp_path / "VN.zip"
    with ZipFile(archive_path, "w") as archive:
        archive.writestr(
            "VN.txt",
            "\n".join(
                [
                    _geonames_line("1"),
                    _geonames_line("2", lat="nan"),
                    _geonames_line("3"),
                    _geonames_line("3", "Bản B"),
                ]
            ),
        )
    assert adapter.validate_raw(archive_path).passed
    rows = parse_geonames(archive_path, object_id="raw-gn", run_id="test", parser_version="v1")
    result = evaluate_static_object(
        "geonames_place_raw",
        {"object_id": "raw-gn"},
        rows,
        default_static_quality_policy(),
    )
    assert [row["geoname_id"] for row in result.accepted_rows] == ["1"]
    assert len(result.rejected_rows) == 3
    pa.Table.from_pylist(
        list(result.accepted_rows), schema=table_schema(("bronze", "geonames_place_raw"))
    )
    archive_path.write_bytes(b"truncated")
    assert not adapter.validate_raw(archive_path).passed


def _publish(places, prior=(), version="v1"):
    communes = Boundaries([("03646", box(103, 21, 104, 22))])
    basins = Boundaries([(BASIN, box(103, 21, 104, 22))])
    return catalog_rows(
        list(assign_places(places, communes, basins)),
        prior,
        version=version,
        boundary_version="admin",
        basin_version="basin",
        run_id="run",
    )


def test_close_same_name_preserves_evidence_and_published_id():
    geo = Place("geonames_vnm", "1", "geo", "Bản A", "populated_place", Point(103.05, 21.05))
    osm = Place(
        "geofabrik_vietnam_snapshot", "node/1", "osm", "Bản A", "village", Point(103.05001, 21.05)
    )
    (original,) = _publish([geo])
    (merged,) = _publish([osm, geo], [original], "v2")
    assert merged["settlement_id"] == original["settlement_id"]
    assert merged["settlement_type"] == "village"
    assert len(json.loads(merged["source_refs"])) == 2
    assert next(catalog_settlement_points([merged])).settlement_id == original["settlement_id"]


def test_ambiguous_candidates_are_left_separate():
    geo = Place("geonames_vnm", "1", "geo", "Bản A", "populated_place", Point(103.05, 21.05))
    osm_a = Place(
        "geofabrik_vietnam_snapshot", "node/1", "osm", "Bản A", "village", Point(103.05001, 21.05)
    )
    osm_b = Place(
        "geofabrik_vietnam_snapshot", "node/2", "osm", "Bản A", "village", Point(103.05002, 21.05)
    )
    rows = _publish([geo, osm_a, osm_b])
    assert len(rows) == 3
    assert all(row["quality_status"] == "warning" for row in rows)


def test_new_graph_keeps_unsnapped_settlement_and_uses_catalog_evidence():
    geo = Place("geonames_vnm", "1", "geo", "Bản A", "populated_place", Point(103.05, 21.05))
    (settlement,) = _publish([geo])
    rows = {
        "dim_basin": [
            {
                "basin_id": BASIN,
                "basin_version": "basin",
                "crs": "EPSG:4326",
                "geometry_wkb": to_wkb(box(103, 21, 104, 22)),
            }
        ],
        "dim_settlement": [settlement],
        "road_access_point": [
            {
                "access_point_id": "p1",
                "access_build_version": "a1",
                "source_version": "v1",
                "source_feature_id": "1",
                "point_type": "settlement",
                "snap_status": "too_far",
                "settlement_id": settlement["settlement_id"],
                "settlement_version": settlement["settlement_version"],
            }
        ],
    }
    pins = {f"silver.{name}": i for i, name in enumerate(rows, 1)}
    result = project(rows, pins, STAMP)
    settlement_nodes = [
        node for node in result.nodes.values() if node["node_type"] == "SettlementNode"
    ]
    assert len(settlement_nodes) == 1
    assert settlement_nodes[0]["source_table"] == TABLE
    assert {edge["predicate"] for edge in result.edges.values()} == {
        "LOCATED_IN",
        "HAS_ACCESS_POINT",
    }


def test_published_settlement_build_skips_same_inputs(tmp_path, monkeypatch):
    catalog = SqlCatalog("settlements_test", uri="sqlite:///:memory:", warehouse=tmp_path.as_uri())
    paths = ProjectPaths.discover(ROOT)
    runtime = SettlementRuntime(paths, catalog)
    runtime.boundary_path = tmp_path / "communes.parquet"
    gpd.GeoDataFrame(
        {"current_commune_code": ["03646"]}, geometry=[box(103, 21, 104, 22)], crs="EPSG:4326"
    ).to_parquet(runtime.boundary_path)
    basin_pin, geo_pin, osm_pin = (
        PinnedSnapshot(BASINS, 123),
        PinnedSnapshot(GEONAMES, 124),
        PinnedSnapshot(OSM, 125),
    )

    def published(_catalog, job, refs):
        if job == "silver_basin_topology":
            # Basin topology stores its signature at the top level of the audit, outside build_metadata.
            run = {"metrics_json": json.dumps({"build_signature": "0123456789abcdef000000"})}
            return run, {}, {(BASINS, "output"): basin_pin}
        return latest_audited_build(_catalog, job, refs)

    from flashflood_data.pipelines.silver_settlements import runtime as module

    monkeypatch.setattr(module, "latest_audited_build", published)
    monkeypatch.setattr(
        runtime,
        "_audited_bronze",
        lambda source, _name: (geo_pin, "geo") if source == "geonames_vnm" else (osm_pin, "osm"),
    )
    # Produce an audited Iceberg output using fixtures for the pinned source fetches.
    geo = Place("geonames_vnm", "1", "geo", "Bản A", "populated_place", Point(103.05, 21.05))
    monkeypatch.setattr(runtime, "_read_places", lambda _plan, _pins: iter((geo,)))

    class Scan:
        def to_arrow(self):
            return pa.Table.from_pylist(
                [
                    {
                        "basin_id": BASIN,
                        "geometry_wkb": to_wkb(box(103, 21, 104, 22)),
                        "crs": "EPSG:4326",
                    }
                ]
            )

    monkeypatch.setattr(module, "pinned_rows", lambda *_args, **_kwargs: Scan())
    runtime.store.ensure_table(("meta", "pipeline_runs"))
    first = runtime.plan()
    assert first.basin_version == "basin-0123456789abcdef"
    published_result = runtime.publish(first, orchestrator_run_id="a")
    assert published_result["rows"] == 1
    second = runtime.plan()
    assert second.build_signature == first.build_signature
    assert runtime.publish(second, orchestrator_run_id="b")["status"] == "skipped"
    rows = catalog.load_table(TABLE).scan().to_arrow().to_pylist()
    assert len(rows) == 1 and rows[0]["basin_id"] == BASIN
