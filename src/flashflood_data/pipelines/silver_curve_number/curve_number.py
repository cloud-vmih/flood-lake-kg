"""Build composite basin curve numbers from the versioned TR-55 and ARC tables."""

from __future__ import annotations

from bisect import bisect_left
from dataclasses import dataclass
from math import fsum, isclose, isfinite
from pathlib import Path
from typing import Literal, Self

import yaml
from pydantic import BaseModel, ConfigDict, StrictInt, model_validator

from flashflood_data.pipelines.silver_curve_number.config import PERMANENT_WATER_CLASS
from flashflood_data.pipelines.silver_curve_number.overlay import BasinComposition

_SOIL_GROUPS = {"A", "B", "C", "D"}
_SOURCE_HSG_CODES = {1: "A", 2: "B", 3: "C", 4: "D", 11: "A/D", 12: "B/D", 13: "C/D", 14: "D/D"}


class _WorldCoverMapping(BaseModel):
    model_config = ConfigDict(extra="forbid")

    cover: str
    tr55_reference: str | None = None
    assumption: str
    cn_ii: dict[str, StrictInt] | None
    cn_without_hsg: StrictInt | None = None


class CurveNumberLookup(BaseModel):
    model_config = ConfigDict(extra="forbid")

    version: str
    sources: dict[str, str]
    dual_hsg_policy: Literal["undrained"]
    hysogs250m_codes: dict[StrictInt, str]
    worldcover: dict[StrictInt, _WorldCoverMapping]
    arc_policy: Literal["linear_interpolation_reject_outside_table"]
    arc_ii_to_i_iii: dict[StrictInt, tuple[StrictInt, StrictInt]]

    @model_validator(mode="after")
    def _validate_tables(self) -> Self:
        if not self.version.strip():
            raise ValueError("Curve number lookup version is required")
        if self.hysogs250m_codes != _SOURCE_HSG_CODES:
            raise ValueError("HYSOGs250m groups must match the published source codes")
        if self.arc_ii_to_i_iii.keys() != {*range(0, 30, 5), *range(30, 101)}:
            raise ValueError("ARC table must include all rows from NRCS Table 10–1")
        prev_dry = prev_wet = 0
        for average, (dry, wet) in sorted(self.arc_ii_to_i_iii.items()):
            if not (prev_dry <= dry <= average <= wet <= 100 and prev_wet <= wet):
                raise ValueError(f"ARC table has inconsistent values at CN II {average}")
            prev_dry, prev_wet = dry, wet

        for code, mapping in self.worldcover.items():
            if mapping.cn_without_hsg is not None and (
                code != PERMANENT_WATER_CLASS or mapping.cn_without_hsg != 100
                or not mapping.cn_ii or set(mapping.cn_ii.values()) != {100}
            ):
                raise ValueError("Only permanent water with CN 100 may omit HSG")
            if mapping.cn_ii is None:
                continue
            if mapping.cn_ii.keys() != _SOIL_GROUPS:
                raise ValueError(f"WorldCover class {code} requires CN II for soil groups A–D")
            if any(not 30 <= value <= 100 for value in mapping.cn_ii.values()):
                raise ValueError(
                    f"WorldCover class {code} has CN II outside the pilot ARC table range 30–100"
                )
        return self

    def cn_for_class(self, land_cover: int, hsg: int | None) -> int | None:
        mapping = self.worldcover.get(land_cover)
        if mapping is None or mapping.cn_ii is None:
            return None
        if hsg is None:
            return mapping.cn_without_hsg
        soil_group = self.hysogs250m_codes.get(hsg)
        if soil_group is None:
            return None
        return mapping.cn_ii[soil_group.rsplit("/", 1)[-1]]

    def arc_values(self, cn_ii: float) -> tuple[float, float]:
        table = self.arc_ii_to_i_iii
        if cn_ii in table:
            dry, wet = table[cn_ii]
            return float(dry), float(wet)

        knots = sorted(table)
        upper_index = bisect_left(knots, cn_ii)
        if upper_index == 0 or upper_index == len(knots):
            raise ValueError(f"CN II {cn_ii} is outside the ARC table")
        lower, upper = knots[upper_index - 1], knots[upper_index]
        fraction = (cn_ii - lower) / (upper - lower)
        dry_below, wet_below = table[lower]
        dry_above, wet_above = table[upper]
        dry = dry_below + fraction * (dry_above - dry_below)
        wet = wet_below + fraction * (wet_above - wet_below)
        return dry, wet


def load_lookup(path: Path | str) -> CurveNumberLookup:
    with Path(path).open(encoding="utf-8") as source:
        return CurveNumberLookup.model_validate(yaml.safe_load(source))


@dataclass(frozen=True)
class CompositeCurveNumber:
    cn_i: float | None
    cn_ii: float | None
    cn_iii: float | None
    mapped_area_km2: float
    coverage_fraction: float


def composite_cn(composition: BasinComposition, lookup: CurveNumberLookup) -> CompositeCurveNumber:
    basin_area = composition.basin_area_m2
    if not isfinite(basin_area) or basin_area <= 0:
        raise ValueError("Basin composition requires positive basin area")
    all_areas = composition.area_by_class_m2.values()
    if any(not isfinite(area) or area < 0 for area in all_areas):
        raise ValueError("Basin composition requires finite, nonnegative class areas")
    classified_area = fsum(all_areas)
    if classified_area > basin_area and not isclose(classified_area, basin_area, rel_tol=1e-8):
        raise ValueError("Basin composition class area exceeds basin area")

    mapped_areas = []
    for (land_cover, hsg), area in composition.area_by_class_m2.items():
        cn_ii = lookup.cn_for_class(land_cover, hsg)
        if cn_ii is not None and area > 0:
            mapped_areas.append((area, cn_ii))

    mapped_area_m2 = fsum(area for area, _ in mapped_areas)
    if mapped_area_m2 == 0:
        return CompositeCurveNumber(None, None, None, 0.0, 0.0)
    largest_cn = max(cn for _, cn in mapped_areas)
    # Sum departures from the upper bound to keep a basin with CN 100 in range.
    cn_ii = (
        largest_cn + fsum(area * (cn - largest_cn) for area, cn in mapped_areas) / mapped_area_m2
    )
    cn_i, cn_iii = lookup.arc_values(cn_ii)
    mapped_area_m2 = min(mapped_area_m2, basin_area)
    return CompositeCurveNumber(
        cn_i, cn_ii, cn_iii, mapped_area_m2 / 1_000_000, mapped_area_m2 / basin_area
    )
