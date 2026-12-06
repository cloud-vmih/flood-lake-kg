import importlib.util
import sys
from pathlib import Path
from types import ModuleType, SimpleNamespace
from unittest.mock import MagicMock, Mock

import pytest
from shapely import from_wkb
from shapely.geometry import box

from flashflood_data.pipelines.silver_crossings.config import load_crossings_config
from flashflood_data.pipelines.silver_crossings.models import CrossingInputBundle
from flashflood_data.pipelines.silver_crossings.pipeline import (
    configuration_hash,
    plan_crossings_build,
)
from flashflood_data.pipelines.silver_road.pipeline import INPUTS, plan_road_build
from flashflood_data.pipelines.study_area.routing import write_routing_aoi
from flashflood_data.shared.spark.models import PinnedSnapshot

ROOT = Path(__file__).resolve().parents[4]


@pytest.fixture
def preview_loader(monkeypatch):
    def load(name):
        # Exercise the preview orchestrators without launching their Spark engine.
        monkeypatch.setitem(sys.modules, "pyspark", ModuleType("pyspark"))
        sql = ModuleType("pyspark.sql")
        sql.functions = MagicMock()
        monkeypatch.setitem(sys.modules, "pyspark.sql", sql)
        window = ModuleType("pyspark.sql.window")
        window.Window = Mock()
        monkeypatch.setitem(sys.modules, "pyspark.sql.window", window)
        spec = importlib.util.spec_from_file_location(name, ROOT / "spark/jobs" / f"{name}.py")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module

    return load


class GeometryWiringChecked(Exception):
    """Stop before the preview generates statistics from Spark DataFrames."""


def test_road_preview_keeps_routing_edges_for_basin_overlay(preview_loader, tmp_path, monkeypatch):
    module = preview_loader("preview_silver_road")
    module.ROOT = tmp_path
    scope = box(104, 20, 105, 21)
    pin = write_routing_aoi(tmp_path / "dataset/harmonized/aoi", scope)
    write_routing_aoi(tmp_path / "dataset/harmonized/aoi", box(105, 21, 106, 22))
    plan = plan_road_build(
        tuple(PinnedSnapshot(name, n) for n, name in enumerate(INPUTS, 1)),
        source_object_id="osm",
        basin_version="basin",
        config_hash="a" * 64,
        algorithm_version="road",
        policy_id="quality",
        contract_version="v1",
        routing_aoi_version=pin,
    )
    osm, basins = MagicMock(), object()
    module.read_road_inputs = Mock(return_value=(osm, basins))
    module.normalize_roads = MagicMock()
    nodes, edges, retained = object(), Mock(), object()
    edges.cache.return_value = edges
    module.build_road_graph = Mock(return_value=(nodes, edges))
    monkeypatch.setattr(module, "scope_graph_edges", Mock(return_value=retained), raising=False)
    module.scoped_graph = Mock(side_effect=GeometryWiringChecked)
    config = object()
    with pytest.raises(GeometryWiringChecked):
        module.preview(object(), SimpleNamespace(catalog_name="fixture"), plan, config, object())
    wkb = module.normalize_roads.call_args.kwargs["routing_aoi_wkb"]
    assert from_wkb(wkb).equals(scope)
    module.scope_graph_edges.assert_called_once_with(edges, wkb)
    module.scoped_graph.assert_called_once_with(nodes, retained, basins, config, routing=True)


def test_crossings_preview_applies_road_routing_scope_in_detection_and_quality(
    preview_loader, monkeypatch
):
    module = preview_loader("preview_silver_crossings")
    config_path = ROOT / "config/pipelines/silver/river_crossings.yaml"
    config = load_crossings_config(config_path)
    scope_pin = "routing-" + "b" * 64
    scope = box(104, 20, 105, 21)
    bundle = CrossingInputBundle(
        (
            PinnedSnapshot("silver.dim_road_edge", 1),
            PinnedSnapshot("silver.dim_river_reach", 2),
            PinnedSnapshot("silver.dim_basin", 3),
            PinnedSnapshot("bronze.osm_feature_raw", 4),
        ),
        "road",
        "river",
        "basin",
        "road-run",
        "river-run",
        scope_pin,
    )
    plan = plan_crossings_build(
        bundle,
        config,
        "quality",
        configuration_hash(config, (ROOT / config.quality_policy_path).read_bytes()),
    )
    module.ROOT = ROOT
    monkeypatch.setattr(
        sys, "argv", ["preview_silver_crossings", module.json.dumps(plan.to_document())]
    )
    monkeypatch.setattr(
        module,
        "load_routing_aoi",
        Mock(return_value=SimpleNamespace(geometry=scope)),
        raising=False,
    )
    module.build_spark_session = Mock()
    module.read_crossing_inputs = Mock(return_value=(object(), object(), object(), object()))
    module.detect_crossings = Mock()
    module.detect_crossings.return_value.metrics = {}
    module.evaluate_crossings = Mock(side_effect=GeometryWiringChecked)
    with pytest.raises(GeometryWiringChecked):
        module.main()
    module.load_routing_aoi.assert_called_once_with(
        ROOT / "dataset/harmonized/aoi", version=scope_pin
    )
    assert module.detect_crossings.call_args.kwargs["routing_aoi_wkb"] == scope.wkb
    assert module.evaluate_crossings.call_args.kwargs["routing_aoi_wkb"] == scope.wkb
