import { useEffect, useMemo, useState } from "react";

import {
  compareReleaseRoute,
  loadRoutingPoints,
  type ReleaseTarget,
  type RoutingPoint,
  type RouteEndpoint,
  type RoutingResult,
} from "../../api/client";

function message(error: unknown, fallback: string) {
  return error instanceof Error ? error.message : fallback;
}

function pin(endpoint: RouteEndpoint, label?: string): RoutingPoint | undefined {
  if (typeof endpoint === "string") return;
  const { longitude, latitude } = endpoint;
  return {
    access_point_id: `pin/${longitude}/${latitude}`,
    name: label ? "Ghim · " + label : `Ghim · ${latitude.toFixed(5)}, ${longitude.toFixed(5)}`,
    point_type: "pin",
    coordinates: [longitude, latitude],
    is_verified_evacuation_site: false,
    is_simulation_destination: true,
  };
}

export function useRouting(target: ReleaseTarget | null, active: boolean) {
  const releaseId = target?.release_id;
  const timestamp = target?.target_time;
  const simulation_id = target?.simulation_id;
  const graph_version = target?.graph_version;
  const live_scope_id = target?.live_scope_id;
  const key = JSON.stringify([releaseId, timestamp, simulation_id, graph_version, live_scope_id]);
  const [available, setAvailable] = useState<{
    key: string;
    points: RoutingPoint[];
    error?: string;
  } | null>(null);
  const [originId, setOriginId] = useState<RouteEndpoint>("");
  const [destinationId, setDestinationId] = useState<RouteEndpoint>("");
  const [labels, setLabels] = useState<{ origin?: string; destination?: string }>({});
  const [strict, setStrict] = useState(false);
  const [lookahead, setLookahead] = useState(0);
  const [search, setSearch] = useState<{
    key: string;
    result?: RoutingResult;
    error?: string;
    loading?: boolean;
  } | null>(null);
  const [pickSide, setPickSide] = useState<"origin" | "destination" | null>(null);
  const [submission, setSubmission] = useState(0);
  const [visible, setVisible] = useState({ main: true, alternative: true, baseline: true });

  useEffect(() => {
    if (!active || !releaseId || !timestamp) return;
    const controller = new AbortController();
    loadRoutingPoints({ release_id: releaseId, target_time: timestamp, simulation_id, graph_version, live_scope_id }, controller.signal)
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

  useEffect(() => setPickSide(null), [active, key]);

  const options = active && available?.key === key ? available : null;
  const points = options?.points ?? [];
  const origins = points.filter((point) => point.point_type === "settlement");
  const destinations = points.filter(
    (point) => point.is_verified_evacuation_site || point.is_simulation_destination,
  );
  const originPin = useMemo(() => pin(originId, labels.origin), [originId, labels.origin]);
  const destinationPin = useMemo(
    () => pin(destinationId, labels.destination),
    [destinationId, labels.destination],
  );
  const origin =
    options && !options.error
      ? (originPin ?? origins.find((point) => point.access_point_id === originId))
      : undefined;
  const destination =
    options && !options.error
      ? (destinationPin ?? destinations.find((point) => point.access_point_id === destinationId))
      : undefined;
  const ready = Boolean(origin && destination && origin.access_point_id !== destination.access_point_id);
  const searchKey = JSON.stringify([key, originId, destinationId, strict, lookahead, submission]);
  const current = active && search?.key === searchKey ? search : null;

  function changePolicy(nextStrict: boolean, nextLookahead: number) {
    setSubmission(0);
    setPickSide(null);
    setStrict(nextStrict);
    setLookahead(nextLookahead);
    setSearch(null);
  }

  function changePoint(side: "origin" | "destination", id: RouteEndpoint, label?: string) {
    const candidate = typeof id === "string" ? points.find(point => point.access_point_id === id) : undefined;
    const position = candidate?.automatic_snap ? candidate.coordinates : null;
    const endpoint = position ? { longitude: position[0], latitude: position[1] } : id;
    setLabels((old) => ({ ...old, [side]: position ? candidate?.name : label }));
    setSubmission(0);
    setPickSide(null);
    setSearch(null);
    if (side === "origin") setOriginId(endpoint);
    else setDestinationId(endpoint);
  }

  function calculate() {
    if (!ready) return;
    setPickSide(null);
    setSubmission((value) => value + 1);
    setVisible({ main: true, alternative: true, baseline: true });
  }

  function restoreScenario(route: { origin: RouteEndpoint; destination: RouteEndpoint;
    policy_mode: "published" | "strict"; lookahead_hours: number }) {
    setOriginId(route.origin);
    setDestinationId(route.destination);
    setLabels({});
    setStrict(route.policy_mode === "strict");
    setLookahead(route.lookahead_hours);
    setSearch(null);
    setPickSide(null);
    setSubmission((value) => value + 1);
    setVisible({ main: true, alternative: true, baseline: true });
  }

  // Keep a submitted pair across replay hours, but wait for both access points in each release.
  useEffect(() => {
    if (!ready || !submission || !releaseId || !timestamp) return;
    const controller = new AbortController();
    setSearch({ key: searchKey, loading: true });
    compareReleaseRoute(
      { release_id: releaseId, target_time: timestamp, simulation_id, graph_version, live_scope_id },
      originId,
      destinationId,
      controller.signal,
      strict,
      lookahead,
    )
      .then((result) => {
        if (!controller.signal.aborted) setSearch({ key: searchKey, result });
      })
      .catch((error: unknown) => {
        if (!controller.signal.aborted) {
          setSearch({ key: searchKey, error: message(error, "Chưa tính được tuyến từ lakehouse.") });
        }
      });
    return () => controller.abort();
  }, [ready, submission, searchKey, releaseId, timestamp, originId, destinationId, strict, lookahead]);

  const result = ready ? current?.result : undefined;
  const mapResult = useMemo(
    () =>
      result && {
        ...result,
        risk_aware: visible.main ? result.risk_aware : null,
        baseline: visible.baseline ? result.baseline : null,
        alternative: visible.alternative ? result.alternative : null,
        detour: visible.alternative ? result.detour : null,
      },
    [result, visible],
  );

  return {
    origins,
    destinations,
    origin,
    destination,
    changePoint,
    calculate,
    restoreScenario,
    strict,
    lookahead,
    changePolicy,
    simulation: Boolean(originPin || destinationPin) || points.some((point) => point.is_simulation_destination),
    loadingPoints: active && !!target && !options,
    loadingRoute: current?.loading ?? false,
    error: current?.error ?? options?.error,
    result,
    mapResult,
    visible,
    setVisible,
    pickSide: options ? pickSide : null,
    setPickSide,
  };
}
