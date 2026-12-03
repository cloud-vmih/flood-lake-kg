from pathlib import Path

import pytest
import yaml

from flashflood_data.pipelines.silver_curve_number.curve_number import composite_cn, load_lookup
from flashflood_data.pipelines.silver_curve_number.overlay import BasinComposition

LOOKUP_PATH = (
    Path(__file__).resolve().parents[4] / "config/pipelines/silver/curve_number_lookup.yaml"
)


@pytest.fixture
def lookup():
    return load_lookup(LOOKUP_PATH)


def test_composite_weights_tr55_woods_and_converts_with_nrcs_arc_table(lookup):
    composition = BasinComposition(1_000_000, {(10, 2): 600_000, (10, 3): 400_000})

    result = composite_cn(composition, lookup)

    assert (result.cn_i, result.cn_ii, result.cn_iii) == (41, 61, 78)
    assert result.mapped_area_km2 == 1
    assert result.coverage_fraction == 1


def test_arc_interpolates_after_compositing_fractional_cn(lookup):
    composition = BasinComposition(100, {(10, 2): 50, (10, 3): 50})

    result = composite_cn(composition, lookup)

    assert (result.cn_i, result.cn_ii, result.cn_iii) == (42.5, 62.5, 79.5)


def test_dual_hsg_codes_use_group_d_when_drainage_is_unverified(lookup):
    codes = (4, 11, 12, 13, 14)
    composition = BasinComposition(100, {(10, hsg): 20 for hsg in codes})

    result = composite_cn(composition, lookup)

    assert [lookup.cn_for_class(10, code) for code in codes] == [77] * len(codes)
    assert (result.cn_i, result.cn_ii, result.cn_iii) == (59, 77, 89)
    assert result.coverage_fraction == 1


def test_unmapped_codes_and_absent_classes_reduce_coverage(lookup):
    composition = BasinComposition(
        1_000_000,
        {(10, 2): 400_000, (90, 4): 100_000, (101, 3): 100_000, (80, 0): 100_000},
    )

    result = composite_cn(composition, lookup)

    assert (result.cn_i, result.cn_ii, result.cn_iii) == (35, 55, 74)
    assert result.mapped_area_km2 == 0.4
    assert result.coverage_fraction == 0.4


def test_empty_mapped_area_has_no_curve_numbers(lookup):
    result = composite_cn(BasinComposition(100, {(90, 4): 50}), lookup)

    assert (result.cn_i, result.cn_ii, result.cn_iii) == (None, None, None)
    assert result.mapped_area_km2 == result.coverage_fraction == 0


@pytest.mark.parametrize(
    ("land_cover", "arc_values"), [(10, (15, 30, 50)), (50, (94, 98, 99)), (80, (100,) * 3)]
)
def test_mapping_boundaries_and_pilot_water_policy(lookup, land_cover, arc_values):
    result = composite_cn(BasinComposition(100, {(land_cover, 1): 100}), lookup)

    assert (result.cn_i, result.cn_ii, result.cn_iii) == arc_values


def test_water_composite_cannot_round_above_arc_table(lookup):
    area = 93.57216995498905

    result = composite_cn(BasinComposition(area, {(80, 4): area}), lookup)

    assert (result.cn_i, result.cn_ii, result.cn_iii) == (100, 100, 100)


def test_lookup_tracks_version_and_rejects_cn_outside_arc_table(tmp_path, lookup):
    raw = yaml.safe_load(LOOKUP_PATH.read_text())
    raw["version"] = "revised-mapping"
    copy = tmp_path / "lookup.yaml"
    copy.write_text(yaml.safe_dump(raw))

    assert load_lookup(copy).version != lookup.version

    raw["worldcover"][10]["cn_ii"]["A"] = 101
    copy.write_text(yaml.safe_dump(raw))
    with pytest.raises(ValueError, match="ARC table"):
        load_lookup(copy)


def test_composition_rejects_area_counted_more_than_once(lookup):
    with pytest.raises(ValueError, match="exceeds basin area"):
        composite_cn(BasinComposition(100, {(10, 2): 55, (90, 4): 55}), lookup)


def test_only_confirmed_water_can_contribute_cn_without_soil_group(lookup):
    composition = BasinComposition(100, {(10, 2): 70, (80, None): 25, (10, None): 5})

    result = composite_cn(composition, lookup)

    assert result.coverage_fraction == pytest.approx(0.95)
    assert result.cn_ii == pytest.approx((70 * 55 + 25 * 100) / 95)
    assert lookup.cn_for_class(80, None) == 100
    assert lookup.cn_for_class(10, None) is None
    assert lookup.cn_for_class(90, None) is None
