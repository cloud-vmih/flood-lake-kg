import type { Feature, Point, Position } from "geojson";
import type { BasinGeometry } from "../../api/client";
import { useEffect, useState } from "react";

export type Place = Feature<Point, { name: string; rank: number; code: string; district?: boolean }>;

export function useDistrictPlaces(active: boolean) {
  const [labels, setLabels] = useState<Place[]>([]);
  useEffect(() => {
    if (!active || labels.length) return;
    const controller = new AbortController();
    fetch("/geography/districts.geojson", { signal: controller.signal })
      .then((response) => response.json())
      .then(({ features }) => {
        if (!controller.signal.aborted) setLabels(features.map(({ properties }: {
          properties: { name: string; label: Position };
        }): Place => ({
          type: "Feature", geometry: { type: "Point", coordinates: properties.label },
          properties: { name: properties.name, code: properties.name, rank: 1, district: true },
        })));
      })
      .catch(() => undefined);
    return () => controller.abort();
  }, [active, labels.length]);
  return labels;
}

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

export function basinReferencePoint(feature: BasinGeometry["features"][number]) {
  const shape = feature.geometry;
  let width = 0;
  let point: [number, number] | undefined;
  for (const polygon of shape.type === "Polygon" ? [shape.coordinates] : shape.coordinates) {
    const latitudes = polygon[0]?.map(([, y]) => y) ?? [];
    if (!latitudes.length) continue;
    const latitude = (Math.min(...latitudes) + Math.max(...latitudes)) / 2;
    const crossings = polygon.flatMap(ring => ring.flatMap(([x, y], i) => {
      const [nextX, nextY] = ring[(i + 1) % ring.length];
      return (y > latitude) === (nextY > latitude) ? [] : [x + (latitude - y) * (nextX - x) / (nextY - y)];
    })).sort((a, b) => a - b);
    for (let i = 0; i + 1 < crossings.length; i += 2) {
      const span = crossings[i + 1] - crossings[i];
      if (span <= width) continue;
      width = span;
      point = [(crossings[i] + crossings[i + 1]) / 2, latitude];
    }
  }
  return point;
}
export type Focus = {
  point?: Position; basin?: string; routePointId?: string; placeName?: string;
  facilityName?: string; facilityKind?: string; basinGroup?: readonly string[];
};
export const referenceLayers = {
  relief: "Địa hình",
  places: "Địa danh",
  rivers: "Sông",
  roads: "Đường giao thông",
  communes: "Địa giới xã",
  districts: "Địa giới huyện (2020)",
  basins: "Ranh giới lưu vực",
};
export type ReferenceKey = keyof typeof referenceLayers;
export const folddiacritics = (s: string) =>
  s.normalize("NFD").replace(/\p{M}/gu, "").toLowerCase().replace(/đ/g, "d");
