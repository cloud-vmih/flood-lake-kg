import type { GeoJSONSourceDiff } from "maplibre-gl";
import type { BasinGeometry } from "../../api/client";

type Features = BasinGeometry["features"];

export function basinLayerUpdate(previous: Features, next: Features): GeoJSONSourceDiff | null {
  if (!next.length || previous.length !== next.length) return null;
  const seen = new Set<string>();
  for (const [index, feature] of next.entries()) {
    const id = feature.properties.basin_id;
    const prior = previous[index];
    if (!id || seen.has(id) || id !== prior.properties.basin_id) return null;
    seen.add(id);
    if (feature.geometry !== prior.geometry
        && JSON.stringify(feature.geometry) !== JSON.stringify(prior.geometry)) return null;
  }
  return {
    update: next.map(({ properties }) => ({
      id: properties.basin_id,
      removeAllProperties: true,
      addOrUpdateProperties: Object.entries(properties)
        .filter(([, value]) => value !== undefined)
        .map(([key, value]) => ({ key, value })),
    })),
  };
}
