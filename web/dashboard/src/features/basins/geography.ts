import type { Feature, Point, Position } from "geojson";
import type { BasinGeometry } from "../../api/client";
import { useEffect, useState } from "react";

export type Place = Feature<Point, { name: string; rank: number; code: string }>;

export function usePlaces() {
  const [places, setPlaces] = useState<Place[]>([]);
  useEffect(() => {
    const controller = new AbortController();
    fetch("/geography/places.geojson", { signal: controller.signal })
      .then((r) => r.json())
      .then((collection) =>
        setPlaces(collection.features.sort((a: Place, b: Place) => a.properties.rank - b.properties.rank)),
      )
      .catch(() => {
        if (!controller.signal.aborted) setPlaces([]);
      });
    return () => controller.abort();
  }, []);
  return places;
}

// Place names are landmarks. Membership is geometric and never replaces the basin ID.
export function within([x, y]: Position, feature: BasinGeometry["features"][number]) {
  const g = feature.geometry;
  const polygons = g.type === "Polygon" ? [g.coordinates] : g.coordinates;
  function inside(ring: Position[]) {
    let odd = false;
    for (let i = 0, j = ring.length - 1; i < ring.length; j = i++) {
      const [a, b] = ring[i],
        [c, d] = ring[j];
      if (b > y !== d > y && x < ((c - a) * (y - b)) / (d - b) + a) odd = !odd;
    }
    return odd;
  }
  return polygons.some(([outer, ...holes]) => inside(outer) && !holes.some(inside));
}
export type Focus = { point?: Position; basin?: string };
export const referenceLayers = {
  relief: "Địa hình",
  places: "Địa danh",
  rivers: "Sông",
  roads: "Đường giao thông",
  communes: "Địa giới xã",
  basins: "Ranh giới lưu vực",
};
export type ReferenceKey = keyof typeof referenceLayers;
export const folddiacritics = (s: string) =>
  s.normalize("NFD").replace(/\p{M}/gu, "").toLowerCase().replace(/đ/g, "d");
