"""Compare clipped highway lengths and directed access to facilities for one published frame."""

import argparse
import csv
import io
import zipfile

import geopandas as gpd
import numpy as np
import pandas as pd
import shapely
import yaml

from flashflood_data.serving.routing.graph import AccessPoint, Network, Road


def clip(frame, boundary):
    lines = frame.geometry.to_numpy()
    inside = shapely.covers(boundary, lines)
    crossing = ~inside & shapely.intersects(boundary, lines)
    lengths = np.zeros(len(lines))
    lengths[inside] = shapely.length(lines[inside])
    lengths[crossing] = shapely.length(shapely.intersection(lines[crossing], boundary))
    return pd.Series(lengths, index=frame.index)


def reachable(network, points, destinations, closed):
    stack = [network.node(points[i]) for i in destinations]
    seen = set(stack)
    while stack:
        for arc in network.incoming.get(stack.pop(), ()):
            if arc.key not in closed and arc.source not in seen:
                seen.add(arc.source)
                stack.append(arc.source)
    return {i for i, point in points.items() if network.node(point) in seen}, seen


def connected_fraction(roads, pieces):
    fractions = {}
    for edge, a, b in pieces:
        fractions[edge] = fractions.get(edge, 0.0) + b - a
    return roads.road_edge_id.map(fractions).fillna(0)


def write_communes(output, communes, roads, access, fractions, active):
    tree = shapely.STRtree(roads.geometry.values)
    locations = gpd.GeoSeries.from_wkb(access.geometry_wkb, crs=4326).to_crs(32648)
    rows = []
    for commune in communes.itertuples():
        polygon = commune.geometry
        shapely.prepare(polygon)
        part = roads.iloc[tree.query(polygon, predicate="intersects")]
        length = clip(part, polygon)
        places = access.loc[shapely.covers(polygon, locations)]
        origins = places[places.point_type == "settlement"]
        health = places[places.facility_type == "healthcare"]
        total = length.sum()
        connected = length.dot(fractions["release"].loc[part.index])
        base = length.dot(fractions["graph"].loc[part.index])
        rows.append(
            {
                "commune_code": commune.current_commune_code,
                "commune_name": commune.current_commune_name,
                "road_km": total / 1000,
                "eligible_km": length[active.loc[part.index]].sum() / 1000,
                "reachable_healthcare_km": connected / 1000,
                "missing_healthcare_pct": 100 * (1 - connected / total) if total else None,
                "baseline_missing_healthcare_pct": 100 * (1 - base / total) if total else None,
                "settlement_count": len(origins),
                "settlement_snapped": (origins.snap_status == "snapped").sum(),
                "healthcare_count": len(health),
                "healthcare_snapped": (health.snap_status == "snapped").sum(),
            }
        )
    pd.DataFrame(rows).sort_values("commune_code").to_csv(output, index=False, float_format="%.3f")


def audit(archive, boundary_file, reference, output, pbf):
    def read(name):
        with archive.open(name + ".parquet") as f:
            return pd.read_parquet(f)

    print(archive.read("release.txt").decode())
    communes = gpd.read_parquet(boundary_file).to_crs(32648)
    boundary = shapely.union_all(communes.geometry)
    shapely.prepare(boundary)
    access = read("access")
    print(
        "Routing scope", access.groupby(["point_type", "snap_status"]).name.agg(["size", "count"])
    )
    inside = shapely.covers(
        boundary, gpd.GeoSeries.from_wkb(access.geometry_wkb, crs=4326).to_crs(32648)
    )
    access = access[inside & (access.point_type != "external_gateway")]
    print(access.groupby(["point_type", "position_method"]).size())
    if pbf:
        import osmium

        from flashflood_data.pipelines.silver_road_access_points.reader import SETTLEMENT_TAGS

        area = shapely.union_all(communes.to_crs(4326).geometry)
        shapely.prepare(area)
        nodes = osmium.FileProcessor(pbf, osmium.osm.NODE).with_filter(
            osmium.filter.KeyFilter("place")
        )
        places = {
            f"node/{node.id}": node.tags["place"]
            for node in nodes
            if node.tags["place"] in SETTLEMENT_TAGS
            and shapely.intersects_xy(area, node.location.lon, node.location.lat)
        }
        print(
            "Raw place nodes",
            pd.Series(places).value_counts().to_dict(),
            "missing IDs",
            len(places.keys() - set(access.source_feature_id)),
        )
    access["named"] = access.name.fillna("").str.strip().ne("")
    print(access.groupby(["point_type", "snap_status"]).named.agg(["size", "sum"]))
    print("Verified destinations", access.is_verified_evacuation_site.sum())
    snapped = access[access.snap_status == "snapped"]
    origins = snapped[snapped.point_type == "settlement"]
    facilities = snapped[snapped.point_type == "facility"]
    print(access.groupby(["facility_type", "snap_status"]).size())
    print("Facility counts", facilities.groupby("facility_type").named.agg(["size", "sum"]))
    print(
        "Communes with origins",
        sum(
            shapely.intersects(
                shapely.union_all(
                    gpd.GeoSeries.from_wkb(origins.geometry_wkb, crs=4326).to_crs(32648)
                ),
                communes.geometry,
            )
        ),
    )
    osm = gpd.read_parquet(reference).to_crs(32648)
    osm["length"] = clip(osm, boundary)
    with open("config/pipelines/silver/road_routing_profile.yaml") as file:
        car = yaml.safe_load(file)["vehicle_profiles"]["car"]["default_allowed_classes"]
    print("OSM km by class", (osm.groupby("highway")["length"].sum() / 1000).round(2).to_dict())
    ref = osm[osm.highway.isin(car)].groupby("osm_way_id")["length"].sum()
    del osm
    raw = read("roads")
    roads = gpd.GeoDataFrame(
        raw, geometry=gpd.GeoSeries.from_wkb(raw.pop("geometry_wkb"), crs=4326)
    ).to_crs(32648)
    length = clip(roads, boundary)
    roads["clipped"] = length
    represented = roads[roads.highway_class.isin(car)].groupby("osm_way_id").clipped.sum()
    represented.index = represented.index.astype(int)
    print("OSM car ways missing entirely", ((ref > 0) & ~ref.index.isin(represented.index)).sum())
    missing = (ref - represented.reindex(ref.index, fill_value=0)).clip(lower=0)
    print(
        "OSM car km, missing km, percent",
        ref.sum() / 1000,
        missing.sum() / 1000,
        100 * missing.sum() / ref.sum(),
    )
    print(
        "All graph km, surface unknown km",
        length.sum() / 1000,
        length[roads.surface.fillna("").eq("")].sum() / 1000,
    )
    terrain = read("terrain").set_index("road_edge_id").reindex(roads.road_edge_id)
    for key in ["dem_coverage_fraction", "mountain_coverage_fraction"]:
        print(key, np.average(terrain[key].fillna(0), weights=length))
    closed = set(map(tuple, csv.reader(io.TextIOWrapper(archive.open("excluded.csv")))))
    profile = read("profile")
    for side in ("forward", "reverse"):
        f = profile[profile.direction == side].set_index("road_edge_id").reindex(roads.road_edge_id)
        default = True if side == "forward" else ~roads.oneway.to_numpy(dtype=bool)
        roads[side] = (f.access_status == "allowed").to_numpy(dtype=bool) | (
            (f.access_status == "unknown").to_numpy(dtype=bool) & default
        )
        roads[side + "_open"] = roads[side] & ~roads.road_edge_id.isin(
            {e for e, d in closed if d == side}
        )
        print(
            side,
            "changed ETA",
            (
                f.adjusted_travel_time_s.notna() & f.adjusted_travel_time_s.ne(f.base_travel_time_s)
            ).sum(),
        )
    allowed = roads["forward"] | roads["reverse"]
    active = roads.forward_open | roads.reverse_open
    for label, mask in [("graph", allowed), ("release", active)]:
        print(
            label,
            "km",
            length[mask].sum() / 1000,
            "missing %",
            length[~mask].sum() / length.sum() * 100,
        )
        tree = shapely.STRtree(roads.loc[mask, "geometry"].values)
        print(
            "communes with roads",
            sum(bool(len(tree.query(g, predicate="intersects"))) for g in communes.geometry),
        )
    points = {
        i: AccessPoint(str(i), row.road_edge_id, row.edge_fraction) for i, row in snapped.iterrows()
    }
    graph = Network(
        (
            Road(
                row.road_edge_id,
                row.from_node_id,
                row.to_node_id,
                row.length_m,
                forward_allowed=row.forward,
                reverse_allowed=row.reverse,
            )
            for row in roads.itertuples()
        ),
        points.values(),
    )
    health = {}
    for label, blocked in [("graph", set()), ("release", closed)]:
        for group in (None, "healthcare", "shelter"):
            sites = facilities if not group else facilities[facilities.facility_type == group]
            found, seen = reachable(graph, points, sites.index, blocked)
            if group == "healthcare":
                # Count each subsegment once, even if both directions lead to a site.
                pieces = {
                    (a.road.edge_id, min(a.start, a.end), max(a.start, a.end))
                    for node in seen
                    for a in graph.incoming.get(node, ())
                    if a.key not in blocked
                }
                health[label] = connected_fraction(roads, pieces)
                if output and label == "release":
                    write_communes(output, communes, roads, access, health, active)
                lengths = dict(zip(roads.road_edge_id, length))
                total = sum(lengths[edge] * (b - a) for edge, a, b in pieces)
                print(
                    "Can reach healthcare (boundary edges prorated) km",
                    total / 1000,
                    "unreachable %",
                    (1 - total / length.sum()) * 100,
                )
            print(
                label,
                group,
                "origins reachable",
                len(found.intersection(origins.index)),
                "/",
                len(origins),
            )
            found, _ = reachable(graph, points, sites[sites.named].index, blocked)
            print(
                "named to named",
                len(found.intersection(origins[origins.named].index)),
                "/",
                origins.named.sum(),
            )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release")
    parser.add_argument("reference")
    parser.add_argument(
        "--boundary", default="dataset/harmonized/admin/admin_commune_2025.geoparquet"
    )
    parser.add_argument("--communes-csv")
    parser.add_argument("--pbf", help="Optional independent check of settlement node IDs")
    args = parser.parse_args()
    with zipfile.ZipFile(args.release) as archive:
        audit(archive, args.boundary, args.reference, args.communes_csv, args.pbf)
