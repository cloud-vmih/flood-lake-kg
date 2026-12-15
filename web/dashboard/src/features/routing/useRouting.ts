import { useEffect, useRef, useState } from "react";

import {
  compareReleaseRoute, loadRoutingPoints, type ReleaseTarget, type RoutingPoint, type RoutingResult,
} from "../../api/client";

function message(error: unknown, fallback: string) {
  return error instanceof Error ? error.message : fallback;
}

export function useRouting(target: ReleaseTarget | null, active: boolean) {
  const releaseId = target?.release_id;
  const timestamp = target?.target_time;
  const key = JSON.stringify([releaseId, timestamp]);
  const [available, setAvailable] = useState<{
    key: string; points: RoutingPoint[]; error?: string;
  } | null>(null);
  const [originId, setOriginId] = useState("");
  const [destinationId, setDestinationId] = useState("");
  const [strict, setStrict] = useState(false);
  const [lookahead, setLookahead] = useState(0);
  const [search, setSearch] = useState<{
    key: string; result?: RoutingResult; error?: string; loading?: boolean;
  } | null>(null);
  const running = useRef<AbortController | null>(null);

  useEffect(() => {
    if (!active || !releaseId || !timestamp) return;
    const controller = new AbortController();
    loadRoutingPoints({ release_id: releaseId, target_time: timestamp }, controller.signal)
      .then((points) => {
        if (!controller.signal.aborted) {
          setAvailable({ key, points: points.filter((point) => point.coordinates !== null) });
        }
      })
      .catch((error: unknown) => {
        if (!controller.signal.aborted) {
          setAvailable({ key, points: [], error: message(error, "Chưa đọc được các điểm nối đường.") });
        }
      });
    return () => controller.abort();
  }, [active, key, releaseId, timestamp]);

  useEffect(() => () => running.current?.abort(), [active, key]);

  const options = active && available?.key === key ? available : null;
  const points = options?.points ?? [];
  const origins = points.filter((point) => point.point_type === "settlement");
  const destinations = points.filter((point) => point.is_verified_evacuation_site || point.is_simulation_destination);
  const origin = origins.find((point) => point.access_point_id === originId);
  const destination = destinations.find((point) => point.access_point_id === destinationId);
  const searchKey = JSON.stringify([key, strict, lookahead]);
  const current = active && search?.key === searchKey ? search : null;

  function changePolicy(nextStrict: boolean, nextLookahead: number) {
    running.current?.abort();
    setStrict(nextStrict);
    setLookahead(nextLookahead);
    setSearch(null);
  }

  function changePoint(side: "origin" | "destination", id: string) {
    running.current?.abort();
    setSearch(null);
    if (side === "origin") setOriginId(id);
    else setDestinationId(id);
  }

  async function calculate() {
    if (!active || !target || !origin || !destination || originId === destinationId) return;
    running.current?.abort();
    const controller = new AbortController();
    running.current = controller;
    setSearch({ key: searchKey, loading: true });
    try {
      const result = await compareReleaseRoute(target, originId, destinationId, controller.signal, strict, lookahead);
      if (!controller.signal.aborted) setSearch({ key: searchKey, result });
    } catch (error) {
      if (!controller.signal.aborted) {
        setSearch({ key: searchKey, error: message(error, "Chưa tính được tuyến từ lakehouse.") });
      }
    }
  }

  return {
    origins, destinations, origin, destination, changePoint, calculate,
    strict, lookahead, changePolicy,
    simulation: points.some((point) => point.is_simulation_destination),
    loadingPoints: active && !!target && !options,
    loadingRoute: current?.loading ?? false,
    error: current?.error ?? options?.error,
    result: current?.result,
  };
}
