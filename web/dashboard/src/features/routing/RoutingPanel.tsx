import type { ReleaseTarget, RoutePath } from "../../api/client";
import type { useRouting } from "./useRouting";

const number = new Intl.NumberFormat("vi-VN", { maximumFractionDigits: 1 });

const terrainReasons: Record<string, string> = {
  ETA_UNAVAILABLE: "Thiếu ETA để so sánh tuyến theo địa hình.",
  INSUFFICIENT_TERRAIN_COVERAGE: "Độ phủ cao độ chưa đủ để so sánh tuyến.",
  NO_DISTINCT_ALTERNATIVE: "Tìm theo độ dốc vẫn cho cùng tuyến chính.",
  NO_MEASURABLE_IMPROVEMENT: "Chưa tìm được tuyến giảm đủ chiều dài đoạn dốc.",
};

function formatDistance(meters: number) {
  return meters < 1000 ? `${number.format(meters)} m` : `${number.format(meters / 1000)} km`;
}

function RouteSummary({ route, label, alternative = false }: {
  route: RoutePath; label: string; alternative?: boolean;
}) {
  return <div className={"route-summary" + (alternative ? " route-summary-alternative" : "")}>
    <span className="route-swatch" aria-hidden="true" />
    <div>
      <strong>{label}</strong>
      <p>{formatDistance(route.length_m)}{route.travel_time_s == null ? "" : ` · ${number.format(route.travel_time_s / 60)} phút dự kiến`}</p>
      {!!route.warning_distance_m && <p>
        {formatDistance(route.warning_distance_m)} qua lưu vực cảnh báo
        {!!route.priority_review_distance_m && ` · ${formatDistance(route.priority_review_distance_m)} ở mức ưu tiên rà soát`}
      </p>}
    </div>
  </div>;
}

export function RoutingPanel({ target, routing, stale }: {
  target: ReleaseTarget | null;
  routing: ReturnType<typeof useRouting>;
  stale: boolean;
}) {
  const {
    origins, destinations, origin, destination, changePoint, calculate, simulation,
    loadingPoints, loadingRoute, error, result,
  } = routing;
  const duplicate = origin && destination && origin.access_point_id === destination.access_point_id;
  const backup = result?.alternative ?? result?.detour;
  return <section className="basin-panel routing-panel" aria-label="Định tuyến theo mốc hiện tại">
    <div className="routing-heading">
      <h2>Định tuyến</h2>
      {simulation && <span className="routing-badge">Mô phỏng</span>}
    </div>
    {!target ? <p className="muted">Chọn một mốc đã công bố để tìm tuyến.</p> : stale
      ? <p className="muted">Bản phát hành đã quá hạn. Hãy chọn mốc còn hiệu lực.</p>
      : <form className="routing-form" onSubmit={(event) => { event.preventDefault(); void calculate(); }}>
        <label>
          <span className="route-field-mark route-field-origin">A</span>
          <span>Điểm đi</span>
          <select disabled={loadingPoints || !origins.length} value={origin?.access_point_id ?? ""}
            onChange={(event) => changePoint("origin", event.target.value)}>
            <option value="">Chọn điểm đi</option>
            {origins.map((point) => <option key={point.access_point_id} value={point.access_point_id}>{point.name}</option>)}
          </select>
        </label>
        <label>
          <span className="route-field-mark route-field-destination">B</span>
          <span>Điểm đến</span>
          <select disabled={loadingPoints || !destinations.length} value={destination?.access_point_id ?? ""}
            onChange={(event) => changePoint("destination", event.target.value)}>
            <option value="">Chọn điểm đến</option>
            {destinations.map((point) => <option key={point.access_point_id} value={point.access_point_id}>
              {point.name}{point.is_verified_evacuation_site ? " · Đã xác minh" : ""}
            </option>)}
          </select>
        </label>
        <button type="submit" disabled={!origin || !destination || !!duplicate || loadingRoute}>
          {loadingRoute ? "Đang tính tuyến…" : "Tìm tuyến"}
        </button>
        {loadingPoints && <p className="muted" role="status">Đang tải các điểm nối đường…</p>}
        {!loadingPoints && !error && (!origins.length || !destinations.length) &&
          <p className="muted" role="status">Mốc này chưa có đủ điểm đi và điểm đến đã nối vào mạng đường.</p>}
        {duplicate && <p className="muted">Hãy chọn hai điểm khác nhau.</p>}
        {error && <p className="error" role="alert">{error}</p>}
        {result?.status === "NO_VERIFIED_ROUTE" &&
          <p className="muted" role="status">Chưa tìm thấy tuyến đủ dữ liệu giữa hai điểm ở mốc này.</p>}
        {result?.risk_aware && <RouteSummary route={result.risk_aware} label="Tuyến chính" />}
        {backup && <RouteSummary route={backup} label={result?.alternative ? "Tuyến ít dốc hơn" : "Tuyến vòng"} alternative />}
        {result?.risk_aware && !backup && <div className="route-summary" role="status">
          <div>
            <strong>Chưa tìm được tuyến thay thế cho mốc này.</strong>
            {result.alternative_reason && <p>{terrainReasons[result.alternative_reason]}</p>}
          </div>
        </div>}
      </form>}
  </section>;
}
