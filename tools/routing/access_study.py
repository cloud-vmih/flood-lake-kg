"""Offline coverage diagnosis. Read a pinned export, never modify its release."""

import argparse
import hashlib
import json
from pathlib import Path
from zipfile import ZipFile

import geopandas as gpd
import numpy as np
import pandas as pd
import rasterio
import shapely as sh
import yaml
from scipy.sparse import csr_matrix
from scipy.sparse.csgraph import breadth_first_order

from flashflood_data.pipelines.silver_road_access_points import reader
from flashflood_data.pipelines.silver_road_access_points.snap import RoadCandidate, SnapIndex
from flashflood_data.pipelines.silver_road_routing_profile.config import CONFIG_PATH, load_config


def connection_ranges(start, end, forward, reverse, sites):
    """For each oriented line, find fractions reaching any destination in either direction."""
    n = max(start.max(), end.max()) + 1
    seeds = set()
    hi, lo = np.full(len(start), -1.0), np.full(len(start), 2.0)
    for i, f in sites:
        if forward[i] or f == 0:
            seeds.add(start[i])
        if reverse[i] or f == 1:
            seeds.add(end[i])
        if forward[i]:
            hi[i] = max(hi[i], f)
        if reverse[i]:
            lo[i] = min(lo[i], f)
    # Add a virtual sink, then traverse incoming arcs once for all sites.
    rows = np.r_[end[forward], start[reverse], np.full(len(seeds), n, dtype=int)]
    cols = np.r_[start[forward], end[reverse], np.array(sorted(seeds), dtype=int)]
    matrix = csr_matrix((np.ones(len(rows), dtype=bool), (rows, cols)), shape=(n + 1, n + 1))
    visited = np.zeros(n + 1, dtype=bool)
    visited[breadth_first_order(matrix, n, return_predecessors=False)] = True
    hi[forward & visited[end]] = 1
    lo[reverse & visited[start]] = 0
    hi[visited[start] & (hi < 0)] = 0
    lo[visited[end] & (lo > 1)] = 1
    return hi, lo


def covered(ranges, indices, fractions):
    hi, lo = ranges
    return (fractions <= hi[indices]) | (fractions >= lo[indices])


def read_graph(archive, detail_file):
    def read(name):
        return pd.read_parquet(archive.open(name + ".parquet"))

    roads = read("roads").set_index("road_edge_id")
    lines = gpd.GeoSeries.from_wkb(roads.pop("geometry_wkb"), crs=4326).to_crs(32648).to_numpy()
    node, _ = pd.factorize(pd.concat([roads.from_node_id, roads.to_node_id]))
    start, end = np.split(node, 2)
    profile = read("profile")
    excluded = pd.read_csv(
        archive.open("exclusion_reasons.csv"), names=["id", "direction", "reason"]
    )
    detail = pd.read_csv(detail_file)
    release_id, stamp, _ = archive.read("release.txt").decode().splitlines()
    if (
        set(detail.release_id) != {release_id}
        or set(detail.target_time) != {stamp}
        or detail.duplicated(["road_edge_id", "direction"]).any()
        or detail.snapshot.nunique() != 1
    ):
        raise ValueError("Mismatched source of road exceptions")
    masks = {}
    for side in ["forward", "reverse"]:
        part = profile.loc[profile.direction == side].set_index("road_edge_id").loc[roads.index]
        default = True if side == "forward" else ~roads.oneway.to_numpy(dtype=bool)
        allowed = part.access_status.eq("allowed").to_numpy(dtype=bool) | (
            part.access_status.eq("unknown").to_numpy(dtype=bool) & default
        )
        reasons = excluded.loc[excluded.direction == side].set_index("id").reason
        codes = detail[detail.direction == side].set_index("road_edge_id").reason_codes
        unknown = reasons[reasons == "EXCLUDED_UNKNOWN"].index
        if not unknown.isin(codes.index).all():
            raise ValueError("Missing exception detail for excluded directions")
        codes = codes.loc[unknown]
        for group, deny in {
            "base": [],
            "kg_only": codes[codes.str.contains("KG_ROAD_COVERAGE_MISSING")].index,
            "mapping_only": codes[codes.str.contains("ROAD_MAPPING_INCOMPLETE")].index,
            "assessment_only": codes[codes.str.contains("BASIN_ASSESSMENT_UNKNOWN")].index,
            "direction_only": codes[codes.str.contains("DIRECTION_ACCESS_UNKNOWN")].index,
            "kg_assessment": codes[
                codes.str.contains("KG_ROAD_COVERAGE_MISSING|BASIN_ASSESSMENT_UNKNOWN")
            ].index,
            "mapping_assessment": codes[
                codes.str.contains("ROAD_MAPPING_INCOMPLETE|BASIN_ASSESSMENT_UNKNOWN")
            ].index,
            "published": reasons.index,
            "unknown_only": reasons[reasons == "EXCLUDED_UNKNOWN"].index,
            "risk_only": reasons[reasons != "EXCLUDED_UNKNOWN"].index,
        }.items():
            masks.setdefault(group, []).append(allowed & ~roads.index.isin(deny))
    terrain = read("terrain").set_index("road_edge_id").loc[roads.index]
    return roads, lines, (start, end), masks, read("access"), terrain


def match_points(access, province, roads, lines, eligible, cfg, document, output):
    existing, review, health = [], [], []
    for row in access.itertuples():
        if row.point_type == "external_gateway":
            continue
        point = sh.from_wkb(row.geometry_wkb)
        if not province.covers(point):
            continue
        source = reader.AccessPoint(
            row.point_type,
            row.source_feature_id,
            "pinned",
            point,
            row.position_method,
            facility_type=row.facility_type if row.point_type == "facility" else None,
            name=row.name,
        )
        existing.append(source)
        if row.snap_status != "snapped":
            review.append((source, row.snap_status))
        elif source.facility_type == "healthcare":
            health.append((roads.index.get_loc(row.road_edge_id), row.edge_fraction))
    candidates = list(
        reader.unique_supplements(
            existing, reader.supplemental_points(document, "preview"), province
        )
    )
    ids = np.where(eligible)[0]
    tree = sh.STRtree(lines[ids])
    entries, new_health, previews = [], [], []
    for item, status in [*review, *[(item, "new") for item in candidates]]:
        point = reader.project(item.point, "EPSG:4326", "EPSG:32648")
        # Show the runner-up and nearest distance even for points beyond the accepted radius.
        near = ids[tree.query(point, predicate="dwithin", distance=cfg["max_distance_m"])]
        if not len(near):
            near = [ids[tree.nearest(point)]]
        near = sorted(near, key=lambda j: (lines[j].distance(point), roads.index[j]))
        options = [
            RoadCandidate(
                roads.index[i],
                lines[i],
                start_node=roads.from_node_id.iat[i],
                end_node=roads.to_node_id.iat[i],
            )
            for i in near
        ]
        hit = SnapIndex(
            options, max_distance_m=cfg["max_distance_m"], ambiguity_m=cfg["ambiguity_m"]
        ).snap(point)
        entries.append(
            {
                "feature": item.source_feature_id,
                "kind": item.facility_type or item.point_type,
                "name": item.name,
                "lon": item.point.x,
                "lat": item.point.y,
                "previous": status,
                "nearest_m": round(lines[near[0]].distance(point), 2),
                "second_m": round(lines[near[1]].distance(point), 2) if len(near) > 1 else None,
                "nearest_edge": roads.index[near[0]],
                "second_edge": roads.index[near[1]] if len(near) > 1 else None,
                "preview": hit.snap_status,
            }
        )
        if hit.snap_status == "snapped":
            if item.facility_type == "healthcare":
                new_health.append((roads.index.get_loc(hit.road_edge_id), hit.edge_fraction))
            if status == "new":
                previews.append(item)
    df = pd.DataFrame(entries)
    df[df.previous != "new"].to_csv(output / "access_review.csv", index=False)
    df[(df.previous == "new") & (df.preview != "snapped")].to_csv(
        output / "candidates_review.csv", index=False
    )
    print("Previous", df[df.previous != "new"].groupby(["previous", "preview"]).size().to_dict())
    print("New", df[df.previous == "new"].groupby(["kind", "preview"]).size().to_dict())
    return health, new_health, previews


def sample_population(lines, eligible, masks, weights, cells, cfg):
    """Unique ground-level road within 100 m, then apply release state. No snapping past an exclusion."""
    idx = np.flatnonzero(eligible)
    tree = sh.STRtree(lines[idx])
    sums = {k: 0.0 for k in ["far", "ambiguous", "attached", *masks]}
    for offset in range(0, len(cells), 2048):
        points = cells[offset : offset + 2048]
        pop = weights[offset : offset + 2048]
        a, b = tree.query(points, predicate="dwithin", distance=cfg["max_distance_m"])
        b = idx[b]
        distance = sh.distance(points[a], lines[b])
        order = np.lexsort((b, distance, a))
        a, b, distance = a[order], b[order], distance[order]
        unique, first, counts = np.unique(a, return_index=True, return_counts=True)
        ties = (counts > 1) & (
            distance[np.minimum(first + 1, len(distance) - 1)] - distance[first]
            <= cfg["ambiguity_m"]
        )
        sums["far"] += pop.sum() - pop[unique].sum()
        sums["ambiguous"] += pop[unique[ties]].sum()
        rows = unique[~ties]
        ix = b[first[~ties]]
        fraction = sh.line_locate_point(lines[ix], points[rows], normalized=True)
        sums["attached"] += pop[rows].sum()
        for key, ranges in masks.items():
            sums[key] += pop[rows][covered(ranges, ix, fraction)].sum()
    return sums


def evaluate(args):
    args.output.mkdir(parents=True, exist_ok=True)
    cfg = yaml.safe_load(Path("config/pipelines/silver/road_access_points.yaml").read_text())
    communes = gpd.read_parquet(args.boundary).to_crs(4326)
    province = sh.union_all(communes.geometry)
    sh.prepare(province)
    with ZipFile(args.release) as archive:
        roads, lines, nodes, masks, access, terrain = read_graph(archive, args.reasons)
        release_id, stamp, road_version = archive.read("release.txt").decode().splitlines()
        print(release_id, stamp, road_version)
    eligible = (
        roads.highway_class.isin(cfg["candidate_highway_classes"])
        & ~roads.bridge.eq(True)
        & ~roads.tunnel.eq(True)
        & roads.osm_layer.fillna("0").isin(["0", ""])
    ).to_numpy(dtype=bool)
    eligible &= masks["base"][0] | masks["base"][1]
    health, additional, preview = match_points(
        access, province, roads, lines, eligible, cfg, args.catalog.read_bytes(), args.output
    )
    print("Healthcare destinations", len(health), "+", len(additional))
    reach = {k: connection_ranges(*nodes, *v, health) for k, v in masks.items()}
    reach["expanded"] = connection_ranges(*nodes, *masks["published"], health + additional)
    both = masks["base"][0] | masks["base"][1]
    weak = connection_ranges(*nodes, both, both, health)
    weak_fraction = np.minimum(1, np.maximum(0, weak[0]) + np.maximum(0, 1 - weak[1]))
    fractions = {
        k: np.minimum(1, np.maximum(0, hi) + np.maximum(0, 1 - lo)) for k, (hi, lo) in reach.items()
    }
    car = load_config(CONFIG_PATH).vehicle_profiles["car"]
    smooth = json.loads(args.sites.read_text())["smoothness"]
    factors = (
        roads.osm_way_id.astype(str)
        .map(smooth)
        .map({k: v.speed_factor for k, v in car.smoothness_adjustments.items()})
    )
    print("Edges with configured smoothness", factors.count())
    for side in ["forward", "reverse"]:
        print(
            side,
            "positive supported uphill",
            (
                (terrain[side + "_uphill_grade_p95_pct"] > 0)
                & (terrain.dem_coverage_fraction >= 0.8)
            ).sum(),
        )
    tree = sh.STRtree(lines)
    existing_origins = access[
        (access.point_type == "settlement") & (access.snap_status == "snapped")
    ]
    existing_shapes = sh.from_wkb(existing_origins.geometry_wkb.to_numpy())
    preview_names = []
    for item in preview:
        area = communes.loc[communes.geometry.intersects(item.point)]
        if area.empty:
            continue
        code = area.iloc[0].current_commune_code
        preview_names.append(
            {
                "id": item.source_feature_id,
                "name": item.name,
                "kind": item.facility_type or item.point_type,
                "code": code,
                "commune": area.iloc[0].current_commune_name,
                "longitude": item.point.x,
                "latitude": item.point.y,
            }
        )
    if args.web_preview:
        args.web_preview.write_text(
            json.dumps(
                {
                    "road_version": road_version,
                    "release_id": release_id,
                    "sha256": hashlib.sha256(args.catalog.read_bytes()).hexdigest(),
                    "candidates": preview_names,
                },
                ensure_ascii=False,
                separators=(",", ":"),
            ).replace('},{"id":', '},\n{"id":')
            + "\n"
        )
    with rasterio.open(args.population) as raster:
        data = raster.read(1, masked=True)
        rr, cc = np.where((data > 0).filled(False))
        weights = data.data[rr, cc].astype(float)
        x, y = rasterio.transform.xy(raster.transform, rr, cc)
        geo = gpd.GeoSeries(sh.points(x, y), crs=raster.crs).to_crs(32648)
    # Assign each positive pixel to at most one administrative unit by its centre.
    projected = communes.to_crs(32648)
    ids, units = sh.STRtree(projected.geometry.values).query(geo.values, predicate="intersects")
    assignments = np.full(len(geo), -1)
    assignments[ids] = units
    records = []
    for i, unit in enumerate(projected.itertuples()):
        area = unit.geometry
        sh.prepare(area)
        indices = tree.query(area, predicate="intersects")
        lengths = sh.length(lines[indices])
        cut = ~sh.covers(area, lines[indices])
        lengths[cut] = sh.length(sh.intersection(area, lines[indices[cut]]))
        lost = {
            key + "_missing_pct": 100 * (1 - np.average(v[indices], weights=lengths))
            for key, v in fractions.items()
        }
        here = assignments == i
        sums = sample_population(lines, eligible, reach, weights[here], geo.to_numpy()[here], cfg)
        old = int(sh.covers(communes.geometry.iloc[i], existing_shapes).sum())
        extra = sum(
            p["code"] == unit.current_commune_code and p["kind"] == "settlement"
            for p in preview_names
        )
        records.append(
            dict(
                code=unit.current_commune_code,
                commune=unit.current_commune_name,
                **lost,
                disconnected_undirected_pct=100
                * (1 - np.average(weak_fraction[indices], weights=lengths)),
                old_origins=old,
                extra_origins=extra,
                population=weights[here].sum(),
                **sums,
            )
        )
    report = pd.DataFrame(records)
    report.to_csv(args.output / "population_access.csv", index=False, float_format="%.3f")
    print(report.nlargest(5, "published_missing_pct").iloc[:, :7].to_string(index=False))
    print(report.loc[:, "old_origins":].sum())
    print(
        "Communes",
        int((report.old_origins > 0).sum()),
        int(((report.old_origins + report.extra_origins) > 0).sum()),
    )
    return preview


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("release", type=Path)
    p.add_argument("sites", type=Path)
    p.add_argument(
        "--catalog", type=Path, default=Path("config/pipelines/silver/road_candidates.geojson")
    )
    p.add_argument("--boundary", default="dataset/harmonized/admin/admin_commune_2025.geoparquet")
    p.add_argument("--population", default="dataset/harmonized/rasters/worldpop_2025.tif")
    p.add_argument("--reasons", type=Path, required=True)
    p.add_argument("--web-preview", type=Path)
    p.add_argument("--output", type=Path, default=Path("docs/runbooks/road_access_study"))
    evaluate(p.parse_args())
