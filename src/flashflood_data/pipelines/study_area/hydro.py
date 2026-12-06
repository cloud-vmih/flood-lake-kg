"""HydroBASINS selection used to construct local and national AOIs."""

import geopandas as gpd
import pandas as pd
from shapely.geometry.base import BaseGeometry


def _ids(frame: gpd.GeoDataFrame, column: str) -> pd.Series:
    if column not in frame.columns:
        raise ValueError(f"hydro layer is missing required {column} column")
    return pd.to_numeric(frame[column], errors="raise").astype("int64")


def merge_required_basins(
    national: gpd.GeoDataFrame,
    local: gpd.GeoDataFrame,
) -> gpd.GeoDataFrame:
    """Retain every local basin in the national selection using authoritative IDs."""
    if national.crs is None or local.crs is None:
        raise ValueError("basin selections must have a CRS")
    required = local.to_crs(national.crs)
    national_ids, local_ids = _ids(national, "HYBAS_ID"), _ids(required, "HYBAS_ID")
    if national_ids.duplicated().any() or local_ids.duplicated().any():
        raise ValueError("basin selection contains duplicate HYBAS_ID values")
    result = gpd.GeoDataFrame(
        pd.concat(
            [
                national.assign(HYBAS_ID=national_ids),
                required.assign(HYBAS_ID=local_ids).loc[~local_ids.isin(national_ids)],
            ],
            ignore_index=True,
        ),
        geometry="geometry",
        crs=national.crs,
    )
    return result.sort_values("HYBAS_ID").reset_index(drop=True)


def select_basins_with_upstream(
    basins: gpd.GeoDataFrame, core: BaseGeometry, hops: int = 1
) -> gpd.GeoDataFrame:
    """Select intersecting basins plus a bounded number of upstream topology hops."""
    if hops < 0:
        raise ValueError("upstream hops must be non-negative")
    if basins.crs is None:
        raise ValueError("basins must have a CRS")
    basin_ids = _ids(basins, "HYBAS_ID")
    if basin_ids.duplicated().any():
        raise ValueError("basin layer contains duplicate HYBAS_ID values")
    downstream = _ids(basins, "NEXT_DOWN")
    direct = set(basin_ids.loc[basins.geometry.intersects(core)])
    selected = set(direct)
    frontier = direct
    for _ in range(hops):
        if not frontier:
            break
        upstream = set(basin_ids.loc[downstream.isin(frontier)])
        selected.update(upstream)
        frontier = upstream
    result = basins.loc[basin_ids.isin(selected)].copy()
    return (
        result.assign(HYBAS_ID=_ids(result, "HYBAS_ID"))
        .sort_values("HYBAS_ID")
        .reset_index(drop=True)
    )
