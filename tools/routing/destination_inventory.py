"""Compile a review list of published and supplemental destination sites in Sơn La."""

import argparse
import json
from pathlib import Path
from zipfile import ZipFile

import geopandas as gpd
import pandas as pd
from shapely import from_wkb
from shapely.geometry import Point


def inventory(release, directory, preview):
    with ZipFile(release) as archive:
        release_id, _, version = archive.read("release.txt").decode().splitlines()
        existing = pd.read_parquet(archive.open("access.parquet"))
    existing = existing[
        existing.facility_type.isin(["healthcare", "shelter", "education", "civic_support"])
    ]
    doc = json.loads(preview.read_text())
    if doc["release_id"] != release_id or doc["road_version"] != version:
        raise ValueError("Use the matching preview and release")
    records = []
    for row in existing.itertuples():
        point = from_wkb(row.geometry_wkb)
        records.append(
            (
                row.source_feature_id,
                row.name,
                row.facility_type,
                point.x,
                point.y,
                "release",
                row.snap_status,
                row.is_verified_evacuation_site,
            )
        )
    for p in doc["candidates"]:
        if p["kind"] != "settlement":
            records.append(
                (
                    p["id"],
                    p["name"],
                    p["kind"],
                    p["longitude"],
                    p["latitude"],
                    "candidate",
                    "snapped",
                    False,
                )
            )
    for row in pd.read_csv(directory / "candidates_review.csv").itertuples():
        if row.kind != "settlement":
            records.append(
                (row.feature, row.name, row.kind, row.lon, row.lat, "candidate", row.preview, False)
            )
    return records


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release", type=Path)
    parser.add_argument("--directory", type=Path, default=Path("docs/runbooks/road_access_study"))
    parser.add_argument(
        "--preview", type=Path, default=Path("web/dashboard/public/geography/route-candidates.json")
    )
    parser.add_argument(
        "--boundary", default="dataset/harmonized/admin/admin_commune_2025.geoparquet"
    )
    args = parser.parse_args()
    units = gpd.read_parquet(args.boundary).to_crs(4326)
    results = []
    for uid, name, category, x, y, origin, status, verified in inventory(
        args.release, args.directory, args.preview
    ):
        units_here = units[units.geometry.covers(Point(x, y))]
        if units_here.empty:
            continue
        results.append(
            (
                units_here.iloc[0].current_commune_name,
                category,
                name,
                x,
                y,
                origin,
                status,
                verified,
                uid,
            )
        )
    df = pd.DataFrame(
        results,
        columns=[
            "commune",
            "category",
            "name",
            "lon",
            "lat",
            "source",
            "snap_status",
            "verified_evacuation_site",
            "id",
        ],
    )
    df.sort_values(["category", "commune", "id"]).to_csv(
        args.directory / "destinations.csv", index=False
    )
    print(df.groupby(["source", "category", "snap_status"]).size())
