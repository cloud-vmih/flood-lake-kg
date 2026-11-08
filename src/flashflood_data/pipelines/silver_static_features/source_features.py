"""Bounded native-grid SoilGrids and categorical WorldCover production transforms."""

from contextlib import ExitStack
from pathlib import Path

import numpy as np
import rasterio
from rasterio.features import geometry_mask
from rasterio.merge import merge
from shapely.geometry import mapping

from flashflood_data.shared.geospatial.zonal import geometry_in_dataset_crs

# Divisors convert stored integers directly to the units of the Silver columns.
SOIL_FIELDS = {
    "clay": ("soil_clay_pct_0_30", 10.0),
    "sand": ("soil_sand_pct_0_30", 10.0),
    "silt": ("soil_silt_pct_0_30", 10.0),
    "bdod": ("bulk_density_kg_dm3_0_30", 100.0),
    "cfvo": ("coarse_fragments_pct_0_30", 10.0),
    "soc": ("soil_organic_carbon_gkg_0_30", 10.0),
    "wv0033": ("field_capacity_m3m3_0_30", 1000.0),
    "wv1500": ("wilting_point_m3m3_0_30", 1000.0),
}
DEPTHS = {"0-5cm": 5, "5-15cm": 10, "15-30cm": 15}
STATISTICS = ("mean", "Q0.05", "Q0.5", "Q0.95")
WORLDCOVER_CODES = (10, 20, 30, 40, 50, 60, 70, 80, 90, 95, 100)


def native_values(paths: list[Path], geometry, *, max_pixels=8_000_000):
    """Read a full basin window, retaining missing/outside-tile cells in coverage."""
    with ExitStack() as stack:
        datasets = [stack.enter_context(rasterio.open(path)) for path in paths]
        if not datasets or datasets[0].crs is None:
            raise ValueError("native raster inputs require a CRS")
        first = datasets[0]
        if any(ds.crs != first.crs or ds.res != first.res for ds in datasets):
            raise ValueError("native tiles must share CRS and resolution")
        target = geometry_in_dataset_crs(geometry, "EPSG:4326", first.crs)
        bounds = target.bounds
        width = int(np.ceil((bounds[2] - bounds[0]) / first.res[0])) + 2
        height = int(np.ceil((bounds[3] - bounds[1]) / first.res[1])) + 2
        if width * height > max_pixels:
            raise ValueError("native basin raster exceeds memory limit")
        data, transform = merge(
            datasets, bounds=bounds, res=first.res, target_aligned_pixels=True,
            nodata=float("nan"), dtype="float64",
        )
        inside = geometry_mask(
            [mapping(target)], out_shape=data.shape[1:], transform=transform, invert=True,
        )
        valid = inside & np.isfinite(data[0])
        total = int(inside.sum())
        return data[0][valid], int(valid.sum()) / total if total else 0.0


def compute_soil(paths, geometry):
    """Thickness-weight 0–30 cm after unit conversion; uncertainty uses clay quantiles."""
    expected = {(prop, depth, stat) for prop in SOIL_FIELDS for depth in DEPTHS for stat in STATISTICS}
    if set(paths) != expected:
        raise ValueError("soil requires 8 properties x 3 depths x 4 statistics")
    aggregates, coverage = {}, []
    for prop, (_, divisor) in SOIL_FIELDS.items():
        for stat in STATISTICS:
            weighted, complete = 0.0, True
            for depth, thickness in DEPTHS.items():
                values, fraction = native_values(paths[(prop, depth, stat)], geometry)
                coverage.append(fraction)
                if values.size:
                    weighted += float(values.mean()) / divisor * thickness / 30
                else:
                    complete = False
            aggregates[prop, stat] = weighted if complete else None
    result = {field: aggregates[prop, "mean"] for prop, (field, _) in SOIL_FIELDS.items()}
    fc, wp = result["field_capacity_m3m3_0_30"], result["wilting_point_m3m3_0_30"]
    result["awc_m3m3_0_30"] = fc - wp if fc is not None and wp is not None else None
    low, median, high = (aggregates["clay", stat] for stat in STATISTICS[1:])
    result["soil_uncertainty_ratio"] = (
        (high - low) / median
        if all(value is not None for value in (low, median, high)) and median > 0 else None
    )
    result["soil_coverage_fraction"] = min(coverage)
    return result


def compute_landcover(paths, geometry):
    values, coverage = native_values(paths, geometry)
    recognized = np.isin(values, WORLDCOVER_CODES)
    denominator = int(recognized.sum())
    def percentage(codes):
        return float(np.isin(values, codes).sum()) / denominator * 100 if denominator else None
    return {
        "forest_pct": percentage((10,)), "cropland_pct": percentage((40,)),
        "artificial_surface_pct": percentage((50,)), "wetland_pct": percentage((90, 95)),
        "landcover_coverage_fraction": coverage * denominator / len(values) if len(values) else 0.0,
    }


ATLAS_FIELDS = {
    "lake_area_pct": "lka_pc_sse", "degree_of_regulation_pct": "dor_pc_pva",
    "upstream_reservoir_volume": "rev_mc_usu", "longterm_inundation_pct": "inu_pc_slt",
    "groundwater_depth_cm": "gwt_cm_sav", "atlas_elevation_mean_m": "ele_mt_sav",
    "atlas_elevation_min_m": "ele_mt_smn", "atlas_elevation_max_m": "ele_mt_smx",
    "atlas_terrain_slope": "slp_dg_sav", "atlas_stream_gradient": "sgr_dk_sav",
    "atlas_mean_annual_runoff_mm": "run_mm_syr", "atlas_discharge_mean": "dis_m3_pyr",
    "atlas_discharge_max": "dis_m3_pmx",
}


def compute_atlas(fields):
    result = {}
    for target, source in ATLAS_FIELDS.items():
        value = fields.get(source)
        result[target] = float(value) if value is not None and np.isfinite(float(value)) and float(value) != -9999 else None
    return result
