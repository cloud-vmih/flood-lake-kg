import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

from flashflood_data.pipelines.gold_scs_cn_reference.models import (
    RAIN_KIND,
    ReferenceRequest,
    expected_samples,
)


def _time(value):
    return datetime.fromisoformat(value).astimezone(timezone.utc)  # noqa: UP017 - Spark uses Python 3.10.


def test_expected_hourly_samples_use_vietnam_season_boundary_and_complete_windows():
    start = _time("2022-05-31T16:00:00+00:00")
    end = _time("2022-06-01T00:00:00+00:00")

    assert expected_samples(start, end) == {
        ("rain_p99", 1, "ALL"): 7,
        ("rain_p99", 3, "ALL"): 5,
        ("rain_p99", 6, "ALL"): 2,
        ("soil_moisture_q33_q67", 1, "DJF"): 0,
        ("soil_moisture_q33_q67", 1, "MAM"): 1,
        ("soil_moisture_q33_q67", 1, "JJA"): 7,
        ("soil_moisture_q33_q67", 1, "SON"): 0,
    }


def test_reference_rejects_use_of_data_from_after_as_of():
    with pytest.raises(ValueError, match="as_of_time"):
        ReferenceRequest.model_validate({
            "reference_start": "2022-01-01T00:00:00Z",
            "reference_end": "2022-02-01T00:00:00Z",
            "as_of_time": "2022-01-10T00:00:00Z",
        })


def test_reference_publish_rerun_reuses_audited_snapshot(tmp_path):
    from pyiceberg.catalog.sql import SqlCatalog

    from flashflood_data.pipelines.gold_basin_flood_assessment.config import load_config
    from flashflood_data.pipelines.gold_basin_flood_assessment.models import WEATHER, digest
    from flashflood_data.pipelines.gold_basin_flood_assessment.runtime import AssessmentRuntime
    from flashflood_data.pipelines.gold_scs_cn_reference.runtime import ReferenceRuntime
    from flashflood_data.shared.gold_scs_cn_reference_tables import REFERENCE, REFERENCE_TABLE
    from flashflood_data.shared.spark.manifest import manifest_key

    root = Path(__file__).resolve().parents[4]
    catalog = SqlCatalog(
        "fixture", uri="sqlite:///:memory:", warehouse=(tmp_path / "iceberg").as_uri(),
    )
    staged = {}
    assessment = object.__new__(AssessmentRuntime)
    assessment.root, assessment.catalog = root, catalog
    assessment.config = load_config(root / "config/pipelines/gold/basin_flood_assessment.yaml")
    assessment.store = SimpleNamespace(exists=staged.__contains__, read=staged.__getitem__)
    assessment._basins = lambda request, cutoff: (101, "basin-version", ["basin"], True)
    audited = assessment._audited_snapshots
    assessment._audited_snapshots = (
        lambda name, **opts: [(202, {})] if name == WEATHER else audited(name, **opts)
    )
    runtime = ReferenceRuntime(assessment)
    conf = {
        "reference_start": "2022-06-01T00:00:00Z", "reference_end": "2022-06-01T12:00:00Z",
        "as_of_time": "2022-06-02T00:00:00Z", "minimum_rain_samples": 2,
        "minimum_moisture_samples": 2,
    }
    request = ReferenceRequest.model_validate(conf)
    plan = runtime.plan(request)
    app = runtime._application(plan)
    set_id = plan["reference_set_id"]
    rows = []
    for (kind, hours, season), count in expected_samples(request.reference_start, request.reference_end).items():
        rain = kind == RAIN_KIND
        rows.append({
            "reference_id": "ref-" + digest([set_id, "basin", kind, hours, season]),
            "reference_set_id": set_id, "basin_id": "basin", "basin_version": "basin-version",
            "reference_kind": kind, "window_hours": hours, "season": season,
            "run_mode": request.run_mode, "rain_source_policy_id": plan["policy"]["rain_source_policy_id"],
            **{key: plan["request"][key] for key in ("reference_start", "reference_end", "as_of_time")},
            "weather_snapshot_id": 202, "sample_count": count, "expected_count": count,
            "minimum_weather_coverage": plan["policy"]["minimum_weather_coverage"],
            "minimum_reference_coverage": request.minimum_reference_coverage, "minimum_samples": 2,
            "quality_status": "passed" if count else "warning", "coverage_fraction": float(bool(count)),
            "p99_mm": 10.0 if rain else None, "q33_m3m3": 0.2 if season == "JJA" else None,
            "q67_m3m3": 0.4 if season == "JJA" else None, "pipeline_run_id": set_id,
        })
    staged[manifest_key(app.output_manifest_uri)] = json.dumps({
        "build_signature": app.build_signature, "rows": rows,
    }).encode()

    first = runtime.publish(runtime.fit(plan), "run-reference-test")
    second = runtime.publish(plan, "run-reference-test-retry")

    assert first["status"] == "succeeded"
    assert second["status"] == "skipped"
    assert first["snapshot_id"] == second["snapshot_id"]
    assert first["usable_rows"] == 4
    assert catalog.load_table(REFERENCE_TABLE).scan().count() == 7
    _, metadata = audited(REFERENCE)[0]
    assert metadata["reference_set_id"] == set_id
    assert metadata["reference_end"] == conf["reference_end"]


def test_spark_reference_counts_contiguous_rain_and_valid_moisture_only():
    spark_session = pytest.importorskip("pyspark.sql").SparkSession
    from pyspark.sql import types as T

    from flashflood_data.pipelines.gold_scs_cn_reference.spark_job import _rain_stats, _soil_stats

    request = ReferenceRequest.model_validate({
        "reference_start": "2022-06-01T00:00:00Z", "reference_end": "2022-06-01T09:00:00Z",
        "as_of_time": "2022-06-01T14:00:00Z",
    })
    rows = []
    for hour in (1, 2, 3, 5, 6, 7, 8):
        stamp = request.reference_start + hour * timedelta(hours=1)
        rows.append(("b", "v", "precipitation", "surface", "gsmap", "gauge_standard_v8", "mm",
                     "interval_sum", float(hour), stamp, stamp - timedelta(hours=1), stamp, stamp,
                     None, 0.95, 1, f"rain-{hour}", "rain-object", "[]"))
    for hour, value, delay in ((2, 0.2, 0), (2, 0.25, 1), (3, 0.5, 20), (5, 0.4, 1)):
        stamp = request.reference_start + hour * timedelta(hours=1)
        rows.append(("b", "v", "soil_moisture", "layer_1", "era5_land", "reanalysis-era5-land",
                     "m3/m3", "instantaneous", value, stamp, stamp, stamp,
                     stamp + delay * timedelta(hours=1), None, 0.9, 1, f"soil-{hour}", "soil-object", "[]"))
    schema = T.StructType([T.StructField(field, kind) for field, kind in (
        ("basin_id", T.StringType()), ("basin_version", T.StringType()), ("variable", T.StringType()),
        ("vertical_level", T.StringType()), ("source_id", T.StringType()), ("source_product", T.StringType()),
        ("unit", T.StringType()), ("value_kind", T.StringType()), ("value", T.DoubleType()),
        ("valid_time", T.TimestampType()), ("window_start", T.TimestampType()),
        ("window_end", T.TimestampType()), ("available_at", T.TimestampType()),
        ("model_run_time", T.TimestampType()), ("valid_coverage_fraction", T.DoubleType()),
        ("source_revision", T.LongType()), ("business_key_hash", T.StringType()),
        ("source_slice_id", T.StringType()), ("quality_flags_json", T.StringType()),
    )])
    spark = (spark_session.builder.master("local[2]").appName("scs-cn-reference-fixture")
             .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "2").getOrCreate())
    try:
        weather = spark.createDataFrame(rows, schema)
        policy = {"minimum_weather_coverage": 0.8, "allow_pdir_now_fallback": True,
                  "allow_era5_precipitation_fallback": True}
        rain = _rain_stats(weather, request, policy).first()
        soil = _soil_stats(weather, request, policy).first()
        assert (rain.samples_1, rain.samples_3, rain.samples_6) == (7, 3, 0)
        assert (rain.p99_1, rain.p99_3, rain.p99_6) == (8.0, 21.0, None)
        assert (soil.season, soil.samples, soil.quantiles) == ("JJA", 2, [0.25, 0.4])
    finally:
        spark.stop()
