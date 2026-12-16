import { CandidatePicker } from "./CandidatePicker";
import { MapPin, Route, X } from "lucide-react";
import "./routing.css";
import type { ReleaseTarget, RoutePath, RoutingPoint } from "../../api/client";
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

function RouteSummary({
  route,
  label,
  kind,
  routing,
}: {
  route: RoutePath;
  label: string;
  kind: "alternative" | "baseline" | "main";
  routing: ReturnType<typeof useRouting>;
}) {
  const { visible, setVisible } = routing;
  const terrain = route.terrain;
  const percent = (fraction: number) => number.format(100 * fraction) + "%";
  const mountain = terrain?.mountain_fraction_of_covered;
  const classified = terrain?.mountain_coverage_fraction;
  return (
    <div className={"route-summary route-summary-" + kind}>
      <label>
        <span className="route-swatch" aria-hidden="true" />
        <strong>{label}</strong>
        <input
          type="checkbox"
          aria-label={"Hiển thị " + label}
          checked={visible[kind]}
          onChange={() => setVisible((current) => ({ ...current, [kind]: !current[kind] }))}
        />
      </label>
      <div className="route-length">
        {formatDistance(route.length_m)}
        <span>
          {route.travel_time_s == null
            ? "Chưa có thời gian"
            : number.format(route.travel_time_s / 60) + " phút dự kiến"}
        </span>
      </div>
      {kind !== "baseline" && route.warning_distance_m === 0 && <p>0 m qua lưu vực cảnh báo</p>}
      {!!route.warning_distance_m && (
        <p className="route-warning">
          {formatDistance(route.warning_distance_m)} qua lưu vực cảnh báo
          {!!route.priority_review_distance_m &&
            ` · ${formatDistance(route.priority_review_distance_m)} ở mức ưu tiên rà soát`}
        </p>
      )}
      {terrain && (
        <details>
          <summary>Địa hình và độ phủ</summary>
          <p>
            Đoạn dốc {formatDistance(terrain.steep_length_m)}
            {terrain.grade_unknown_length_m > 0 &&
              " · Thiếu độ dốc " + formatDistance(terrain.grade_unknown_length_m)}
          </p>
          {terrain.dem_coverage_fraction != null && <p>Phủ DEM {percent(terrain.dem_coverage_fraction)}</p>}
          {mountain != null && classified != null && (
            <p>
              Vùng núi {percent(mountain)} trong phần đã phân loại · Phủ phân loại {percent(classified)}
            </p>
          )}
          {route.steep_reduction_m != null && (
            <p>Giảm {formatDistance(route.steep_reduction_m)} đường dốc so với tuyến chính</p>
          )}
          {route.delta_travel_time_s != null && (
            <p>Chênh ETA {number.format(route.delta_travel_time_s / 60)} phút so với tuyến chính</p>
          )}
        </details>
      )}
    </div>
  );
}

function pointGroups(points: RoutingPoint[]) {
  const labels: Record<string, string> = {
    settlement: "Khu dân cư",
    healthcare: "Cơ sở y tế",
    civic_support: "Công trình công cộng",
    shelter: "Điểm trú theo nguồn",
    education: "Giáo dục",
    power_infrastructure: "Hạ tầng điện",
    emergency_response: "Ứng cứu",
  };
  const groups = new Map<string, RoutingPoint[]>();
  for (const item of points) {
    const label = item.is_verified_evacuation_site
      ? "Điểm sơ tán đã xác minh"
      : labels[item.facility_type || item.point_type] || "Công trình khác";
    if (!groups.has(label)) groups.set(label, []);
    groups.get(label)!.push(item);
  }
  return [...groups];
}

export function RoutingPanel({
  target,
  routing,
  stale,
}: {
  target: ReleaseTarget | null;
  routing: ReturnType<typeof useRouting>;
  stale: boolean;
}) {
  const {
    origins,
    destinations,
    origin,
    destination,
    changePoint,
    calculate,
    simulation,
    pickSide,
    setPickSide,
    loadingPoints,
    loadingRoute,
    error,
    result,
    strict,
    lookahead,
    changePolicy,
  } = routing;
  const duplicate = origin && destination && origin.access_point_id === destination.access_point_id;
  const backup = result?.alternative ?? result?.detour;
  return (
    <section className="basin-panel routing-panel" aria-label="Định tuyến theo mốc hiện tại">
      <div className="routing-heading">
        <h2>Định tuyến</h2>
        {simulation && <span className="routing-badge">Mô phỏng</span>}
      </div>
      {!target ? (
        <p className="muted">Chọn một mốc đã công bố để tìm tuyến.</p>
      ) : stale ? (
        <p className="muted">Bản phát hành đã quá hạn. Hãy chọn mốc còn hiệu lực.</p>
      ) : (
        <form
          className="routing-form"
          onSubmit={(event) => {
            event.preventDefault();
            void calculate();
          }}
        >
          {(["origin", "destination"] as const).map((side) => {
            const from = side === "origin";
            const points = from ? origins : destinations;
            const point = from ? origin : destination;
            const label = from ? "Điểm đi" : "Điểm đến";
            const picking = pickSide === side;
            const action = from ? "Chọn điểm đi trên bản đồ" : "Chọn điểm đến trên bản đồ";
            return (
              <div key={side} className="route-stop">
                <span className={"route-field-mark route-field-" + side}>{from ? "A" : "B"}</span>
                <label>
                  {label}
                  <select
                    disabled={loadingPoints}
                    value={point?.access_point_id ?? ""}
                    onChange={(event) => changePoint(side, event.target.value)}
                  >
                    <option value="">{from ? "Chọn điểm đi" : "Chọn điểm đến"}</option>
                    {point?.point_type === "pin" && <option value={point.access_point_id}>{point.name}</option>}
                    {pointGroups(points).map(([group, items]) => (
                      <optgroup label={group} key={group}>
                        {items.map((item) => (
                          <option key={item.access_point_id} value={item.access_point_id}>
                            {item.name}
                            {item.catalog_id ? " · Bổ sung" : ""}
                            {!from && item.is_verified_evacuation_site ? " · Đã xác minh" : ""}
                          </option>
                        ))}
                      </optgroup>
                    ))}
                  </select>
                </label>
                <button
                  type="button"
                  title={action}
                  aria-label={action}
                  disabled={loadingPoints}
                  aria-pressed={picking}
                  onClick={() => setPickSide(picking ? null : side)}
                >
                  {picking ? <X size={17} /> : <MapPin size={17} />}
                </button>
              </div>
            );
          })}
          {!origins.some((point) => point.from_settlement_catalog) && (
            <CandidatePicker choose={changePoint} existing={[...origins, ...destinations]} />
          )}
          <p className="muted" role="status">
            {pickSide
              ? "Phóng to và bấm lên một đoạn đường hoặc chọn chấm có sẵn. Ưu tiên đoạn cách xa giao lộ."
              : "Bấm nút ghim cạnh A hoặc B để chọn vị trí bất kỳ trên bản đồ."}
          </p>
          {result?.pins && Object.keys(result.pins).length > 0 && (
            <p className="muted">
              Ghim đã nối vào đường.{" "}
              {(["origin", "destination"] as const).map((side) => {
                const hit = result.pins?.[side];
                return hit
                  ? (side === "origin" ? "A" : "B") + " cách đường " + Math.round(hit.distance_m) + " m. "
                  : "";
              })}
              Quãng đường và thời gian chỉ tính trên mạng đường.
            </p>
          )}
          <label>
            <span>Chính sách tuyến ứng viên</span>
            <select
              value={strict ? "strict" : "published"}
              onChange={(event) => changePolicy(event.target.value === "strict", lookahead)}
            >
              <option value="published">Giảm quãng đường qua vùng cảnh báo</option>
              <option value="strict">Loại mọi đoạn qua vùng cảnh báo</option>
            </select>
          </label>
          <label>
            <span>Kiểm tra các mốc tiếp theo</span>
            <select value={lookahead} onChange={(event) => changePolicy(strict, Number(event.target.value))}>
              <option value={0}>Chỉ mốc đang xem</option>
              {[1, 2, 3, 4, 5, 6].map((hours) => (
                <option key={hours} value={hours}>
                  Thêm {hours} giờ
                </option>
              ))}
            </select>
          </label>
          <button
            className="route-submit"
            type="submit"
            disabled={!origin || !destination || !!duplicate || loadingRoute}
          >
            <Route size={17} /> {loadingRoute ? "Đang tính tuyến…" : "Tìm tuyến"}
          </button>
          <p className="muted">
            Mọi tuyến đều tránh đường đã xác nhận đóng. Kết quả mô phỏng không xác nhận đường an toàn.
          </p>
          {loadingPoints && (
            <p className="muted" role="status">
              Đang tải các điểm nối đường…
            </p>
          )}
          {!loadingPoints && !error && (!origins.length || !destinations.length) && (
            <p className="muted" role="status">
              Mốc này chưa có đủ điểm đi và điểm đến đã nối vào mạng đường.
            </p>
          )}
          {duplicate && <p className="muted">Hãy chọn hai điểm khác nhau.</p>}
          {error && (
            <p className="error" role="alert">
              {error}
            </p>
          )}
          {result?.status === "NO_VERIFIED_ROUTE" && (
            <p className="muted" role="status">
              Chưa tìm thấy tuyến đủ dữ liệu giữa hai điểm ở mốc này.
            </p>
          )}
          {result?.status === "NO_RELIABLE_ROUTE" && (
            <p className="muted" role="status">
              Release thiếu {result.lookahead_missing?.length ?? 0} mốc trong khoảng đã chọn. Chưa có tuyến ứng
              viên.
            </p>
          )}
          {result?.excluded_direction_count !== undefined && result.status !== "NO_RELIABLE_ROUTE" && (
            <p className="muted">
              {result.excluded_direction_count.toLocaleString("vi-VN")} chiều đường bị loại trong mạng tuyến ứng
              viên.
            </p>
          )}
          {result?.risk_aware && (
            <RouteSummary route={result.risk_aware} label="Tuyến chính" kind="main" routing={routing} />
          )}
          {result?.baseline && (
            <RouteSummary
              route={result.baseline}
              label="Tuyến ngắn nhất để đối chứng"
              kind="baseline"
              routing={routing}
            />
          )}
          {result?.baseline && result.risk_aware && (
            <p className="muted">
              {result.risk_aware.length_m === result.baseline.length_m
                ? "Hai tuyến cùng chiều dài."
                : "Tuyến chính " +
                  (result.risk_aware.length_m > result.baseline.length_m ? "dài hơn " : "ngắn hơn ") +
                  formatDistance(Math.abs(result.risk_aware.length_m - result.baseline.length_m)) +
                  " so với đối chứng."}
            </p>
          )}
          {backup && (
            <RouteSummary
              route={backup}
              label={result?.alternative ? "Tuyến ít dốc hơn" : "Tuyến vòng"}
              kind="alternative"
              routing={routing}
            />
          )}
          {result?.risk_aware && !backup && (
            <div className="route-summary" role="status">
              <div>
                <strong>Chưa tìm được tuyến thay thế cho mốc này.</strong>
                {result.alternative_reason && <p>{terrainReasons[result.alternative_reason]}</p>}
              </div>
            </div>
          )}
        </form>
      )}
    </section>
  );
}
