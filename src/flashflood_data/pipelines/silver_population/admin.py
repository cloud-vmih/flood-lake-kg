"""Stage versioned Sơn La regions for the Spark population rollup."""

from pathlib import Path
from typing import Any

from flashflood_data.pipelines.silver_population.config import ADMIN_BOUNDARY_PATHS


def stage_admin_boundaries(
    root: Path, output: Path, versions: dict[str, str], aoi: Any,
) -> None:
    import geopandas as gpd
    import pyarrow as pa
    import pyarrow.parquet as pq
    from shapely import union_all

    rows = [{
        "admin_level": "__aoi",
        "geometry_wkb": aoi.wkb,
    }]
    for boundary_set, path in ADMIN_BOUNDARY_PATHS.items():
        frame = gpd.read_parquet(root / path).to_crs("EPSG:4326")
        if (frame.empty or frame.geometry.isna().any() or frame.geometry.is_empty.any()
                or not frame.geometry.is_valid.all()):
            raise ValueError(f"invalid population admin geometries: {boundary_set}")
        version = versions[boundary_set]

        def region(
            level: str, admin_id: str, name: str, parent: str | None, geometry: Any,
            *, boundary_set=boundary_set, version=version,
        ):
            return {
                "boundary_set": boundary_set,
                "boundary_version": version,
                "admin_level": level,
                "admin_id": admin_id,
                "admin_name": name,
                "parent_admin_id": parent,
                "geometry_wkb": geometry.wkb,
            }

        province_id = "14" if boundary_set == "sonla_2025" else "VNM.SonLa"
        if boundary_set == "sonla_2025":
            if frame[["current_commune_code", "current_commune_name"]].isna().any().any():
                raise ValueError("missing identity in Sơn La 2025 commune boundaries")
            for unit in frame.sort_values("current_commune_code").itertuples(index=False):
                rows.append(region("commune", str(unit.current_commune_code),
                                   unit.current_commune_name, province_id, unit.geometry))
        else:
            fields = ["old_district_name", "old_admin_id", "old_admin_name"]
            if frame[fields].isna().any().any():
                raise ValueError("missing identity in historical Sơn La boundaries")
            for district, units in frame.groupby("old_district_name", sort=True):
                # The harmonized input retains district names, but no district codes.
                district_id = f"{province_id}/{district}"
                rows.append(region("district", district_id, district, province_id,
                                   union_all(units.geometry.values)))
                for unit in units.sort_values("old_admin_id").itertuples(index=False):
                    rows.append(region("commune", unit.old_admin_id, unit.old_admin_name,
                                       district_id, unit.geometry))
        rows.append(region("province", province_id, "Sơn La", None,
                           union_all(frame.geometry.values)))

    schema = pa.schema([
        ("boundary_set", pa.string()), ("boundary_version", pa.string()),
        ("admin_level", pa.string()), ("admin_id", pa.string()), ("admin_name", pa.string()),
        ("parent_admin_id", pa.string()), ("geometry_wkb", pa.binary()),
    ])
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), output)
