import { expect, test } from "@playwright/test";
import type { BasinGeometry } from "../src/api/client";
import { basinLayerUpdate } from "../src/features/basins/basinSource";

const base: BasinGeometry = {
  type: "FeatureCollection",
  features: [{
    type: "Feature",
    properties: { basin_id: "one", rainfall_mm: 0 },
    geometry: { type: "Polygon", coordinates: [[[0, 0], [0, 1], [1, 1], [0, 0]]] },
  }],
};

test("a new assessment window replaces properties while reusing identical geometry", () => {
  const next = JSON.parse(JSON.stringify(base)) as BasinGeometry;
  next.features[0].properties = { basin_id: "one", runoff_mm: 6 };
  const diff = basinLayerUpdate(base.features, next.features);
  expect(diff).toEqual({
    update: [{
      id: "one",
      removeAllProperties: true,
      addOrUpdateProperties: [{ key: "basin_id", value: "one" }, { key: "runoff_mm", value: 6 }],
    }],
  });
});

test("changed boundaries or a different selection require a full source update", () => {
  const moved = JSON.parse(JSON.stringify(base)) as BasinGeometry;
  moved.features[0].geometry = { type: "Polygon", coordinates: [[[0, 0], [0, 2], [2, 2], [0, 0]]] };
  expect(basinLayerUpdate(base.features, moved.features)).toBeNull();
  expect(basinLayerUpdate(base.features, [])).toBeNull();
});
