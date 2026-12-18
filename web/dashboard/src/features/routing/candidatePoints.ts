import { useEffect, useState } from "react";
import type { RoutingPoint } from "../../api/client";

const noPoints: RoutingPoint[] = [];

export function useCandidatePoints(active: boolean) {
  const [points, setPoints] = useState<RoutingPoint[]>();
  useEffect(() => {
    if (!active || points) return;
    const controller = new AbortController();
    type Candidate = { id: string; name: string; commune: string; kind: string; longitude: number; latitude: number };
    fetch("/geography/route-candidates.json", { signal: controller.signal })
      .then((response) => response.json())
      .then(({ candidates }: { candidates: Candidate[] }) => {
        if (!controller.signal.aborted) setPoints(candidates.map((item) => ({
          catalog_id: item.id, access_point_id: "map-candidate:" + item.id,
          name: item.name + " · " + item.commune,
          point_type: item.kind === "education" ? "facility" : "settlement",
          coordinates: [item.longitude, item.latitude],
          is_verified_evacuation_site: false, is_simulation_destination: item.kind === "education",
        })));
      })
      .catch(() => undefined);
    return () => controller.abort();
  }, [active, points]);
  return active ? points ?? noPoints : noPoints;
}
