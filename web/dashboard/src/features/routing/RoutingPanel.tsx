import { RouteGraph } from "./RouteGraph";
import { useId, useState } from "react";
import { MapPin, Route, X } from "lucide-react";
import "./routing.css";
import { isPreview, type ReleaseTarget, type RoutePath, type RoutingPoint } from "../../api/client";
import type { useRouting } from "./useRouting";

const number = new Intl.NumberFormat("vi-VN", { maximumFractionDigits: 1 });
const percent = new Intl.NumberFormat("vi-VN", { style: "percent", maximumFractionDigits: 1 });

const surfaceLabels: Record<string, string> = {
  asphalt: "Nhựa", concrete: "Bê tông", "concrete:plates": "Bê tông", "concrete:lanes": "Bê tông",
  paved: "Đã lát hoặc trải", paving_stones: "Gạch, đá lát", sett: "Gạch, đá lát", cobblestone: "Gạch, đá lát",
  compacted: "Nền nén chặt", fine_gravel: "Sỏi, đá dăm", gravel: "Sỏi, đá dăm", pebblestone: "Sỏi, đá dăm",
  ground: "Đất", dirt: "Đất", earth: "Đất", mud: "Bùn", sand: "Cát", grass: "Cỏ", unpaved: "Chưa trải mặt",
};

const terrainReasons: Record<string, string> = {
  ETA_UNAVAILABLE: "Thiếu ETA để so sánh tuyến theo địa hình.",
  INSUFFICIENT_TERRAIN_COVERAGE: "Độ phủ cao độ chưa đủ để so sánh tuyến.",
  NO_DISTINCT_ALTERNATIVE: "Tìm theo độ dốc vẫn cho cùng tuyến chính.",
  NO_MEASURABLE_IMPROVEMENT: "Chưa tìm được tuyến giảm đủ chiều dài đoạn dốc.",
};

const exposureReasons: Record<string, string> = {
  ASSESSMENT_UNAVAILABLE: "Thiếu đánh giá hoặc ranh giới lưu vực.",
  ASSESSMENT_COVERAGE_INCOMPLETE: "Đánh giá chưa phủ toàn bộ hành trình.",
  ROAD_GEOMETRY_UNAVAILABLE: "Thiếu hình học của đoạn đường.",
};

const exclusionReasons: Record<string, string> = {
  BASIN_WARNING: "Giao lưu vực được gắn cờ",
  EXCLUDED_CONFIRMED_CLOSURE: "Đã ghi nhận đóng đường",
  EXCLUDED_RISK: "Bị loại theo chính sách nguy cơ",
  EXCLUDED_UNKNOWN: "Thiếu dữ liệu đánh giá đoạn đường",
};
const exclusionClock = new Intl.DateTimeFormat("vi-VN", {
  timeZone: "Asia/Ho_Chi_Minh", day: "2-digit", month: "2-digit", hour: "2-digit", minute: "2-digit",
});

function formatDistance(meters: number) {
  return meters < 1000 ? `${number.format(meters)} m` : `${number.format(meters / 1000)} km`;
}

function searchText(value: string) {
  return value.toLowerCase().normalize("NFD").replace(/\p{Diacritic}/gu, "").replace(/đ/g, "d").trim();
}

function StopList({ label, points, point, choose, disabled }: {
  label: string;
  points: RoutingPoint[];
  point?: RoutingPoint;
  choose: (id: string) => void;
  disabled: boolean;
}) {
  const id = useId();
  const [search, setSearch] = useState("");
  const keyword = searchText(search);
  const results = points.filter(item => item.has_source_name !== false && searchText(item.name).includes(keyword));
  const chosen = results.find(item => item.access_point_id === point?.access_point_id ||
    (point?.point_type === "pin" && point.name === "Ghim · " + item.name &&
      item.coordinates?.[0] === point.coordinates?.[0] && item.coordinates?.[1] === point.coordinates?.[1]));
  return <details className="route-stop-list">
    <summary>{"Danh sách " + label.toLowerCase()}</summary>
    <label htmlFor={id}>Tìm {label.toLowerCase()} theo tên</label>
    <input id={id} type="search" value={search} disabled={disabled}
      onChange={event => setSearch(event.target.value)} placeholder="Nhập tên địa điểm" />
    <select aria-label={label + " từ danh sách"}
      value={chosen?.access_point_id ?? ""}
      onChange={event => { if (event.target.value) choose(event.target.value); }} disabled={disabled || !results.length}>
      <option value="">{results.length ? "Chọn địa điểm" : "Không có điểm khớp"}</option>
      {results.map(item => <option key={item.access_point_id} value={item.access_point_id}>
        {item.name}{item.automatic_snap ? " · Tìm đường gần nhất" : ""}
      </option>)}
    </select>
  </details>;
}

function compareDistance(delta: number, quantity: string) {
  if (Math.abs(delta) < 1) return "cùng " + quantity;
  return (delta > 0 ? "thêm " : "bớt ") + formatDistance(Math.abs(delta)) + " " + quantity;
}

function DetourReason({ main, detour }: { main: RoutePath; detour: RoutePath }) {
  const etaDelta = main.travel_time_s == null || detour.travel_time_s == null
    ? null : detour.travel_time_s - main.travel_time_s;
  const warningDelta = main.warning_distance_m == null || detour.warning_distance_m == null
    ? null : detour.warning_distance_m - main.warning_distance_m;
  return <p className="route-comparison">
    Phương án dự phòng khi cần tránh một đoạn trên tuyến chính
    {detour.non_main_distance_m != null && ` (${formatDistance(detour.non_main_distance_m)} ngoài tuyến chính)`}.
    {" So với tuyến chính, "}{compareDistance(detour.length_m - main.length_m, "chiều dài")}
    {etaDelta != null && (Math.abs(etaDelta) < 1 ? " · cùng ETA"
      : " · " + (etaDelta > 0 ? "lâu hơn " : "nhanh hơn ") + number.format(Math.abs(etaDelta) / 60) + " phút")}
    {warningDelta != null && " · " + compareDistance(warningDelta, "qua vùng cảnh báo")}.
  </p>;
}

function surfaceComposition(surface: RoutePath["surface"]) {
  const lengths = new Map<string, number>();
  for (const [tag, length] of Object.entries(surface?.length_m_by_surface ?? {})) {
    const label = Object.hasOwn(surfaceLabels, tag) ? surfaceLabels[tag] : "Loại khác";
    lengths.set(label, (lengths.get(label) ?? 0) + length);
  }
  return [...lengths].sort((a, b) => b[1] - a[1]);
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
  const maxGrade = terrain?.max_uphill_grade_p95_pct;
  const classified = terrain?.mountain_coverage_fraction;
  const mountainCovered = terrain?.mountain_fraction_of_covered;
  const mountainShare = mountainCovered == null || !classified ? null : mountainCovered * classified;
  const surfaces = surfaceComposition(route.surface);
  const surfaceMissing = route.surface?.unknown_length_m;
  const surfaceText = ([label, length]: [string, number]) =>
    label + " " + percent.format(length / route.length_m);
  return (
    <section className={"route-summary route-summary-" + kind} aria-label={label}>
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
      {route.warning_distance_m != null ? (
        <p className="route-warning">
          {formatDistance(route.warning_distance_m)} qua lưu vực cảnh báo
          {route.priority_review_distance_m != null &&
            ` · ${formatDistance(route.priority_review_distance_m)} ở mức ưu tiên rà soát`}
        </p>
      ) : (
        <p className="route-warning">
          Chưa xác định quãng đường qua lưu vực cảnh báo. {exposureReasons[route.exposure_reason ?? ""]}
        </p>
      )}
      <dl className="route-characteristics">
        <div><dt>Dốc lên</dt><dd>
          <strong>{maxGrade == null ? "Chưa có dữ liệu" : `${number.format(maxGrade)}% cao nhất ước tính`}</strong>
          {terrain && (maxGrade != null || terrain.steep_length_m > 0) &&
            <small>{formatDistance(terrain.steep_length_m)}{terrain.steep_grade_threshold_pct != null
              ? " thuộc đoạn có dốc lên từ " + number.format(terrain.steep_grade_threshold_pct) + "%"
              : " đoạn dốc"}</small>}
        </dd></div>
        <div><dt>Mặt đường</dt><dd>
          <strong>{route.length_m > 0 && surfaces.length
            ? surfaces.slice(0, 2).map(surfaceText).join(" · ") : "Chưa có dữ liệu"}</strong>
          {surfaces.length > 2 && <small>Còn {surfaces.length - 2} loại trong phần chi tiết</small>}
        </dd></div>
        <div><dt>Qua vùng núi</dt><dd>
          <strong>{mountainShare == null ? "Chưa có dữ liệu" : percent.format(mountainShare) + " chiều dài tuyến"}</strong>
          {mountainShare != null && classified != null && classified < 0.999 && <small>Phần đã xác định</small>}
        </dd></div>
      </dl>
      {(route.steep_reduction_m != null || route.delta_travel_time_s != null) && <p className="route-comparison">
        {route.steep_reduction_m != null && <>Bớt {formatDistance(route.steep_reduction_m)} đường dốc</>}
        {route.steep_reduction_m != null && route.delta_travel_time_s != null && " · "}
        {route.delta_travel_time_s != null &&
          <>{route.delta_travel_time_s < 0 ? "Nhanh hơn " : route.delta_travel_time_s > 0 ? "Lâu hơn " : "Cùng thời gian"}
            {route.delta_travel_time_s !== 0 && number.format(Math.abs(route.delta_travel_time_s) / 60) + " phút"}</>}
        {" so với tuyến chính"}
      </p>}
      {(terrain || route.surface) && (
        <details className="route-data-coverage">
          <summary>Độ phủ và cách tính</summary>
          <ul>
            {terrain?.dem_coverage_fraction != null && <li>Cao độ DEM phủ {percent.format(terrain.dem_coverage_fraction)} tuyến.</li>}
            {terrain && terrain.grade_unknown_length_m > 0 && <li>Thiếu độ dốc trên {formatDistance(terrain.grade_unknown_length_m)}.</li>}
            {maxGrade != null && <li>Độ dốc ước tính là giá trị P95 lớn nhất trong các đoạn đi qua có đủ dữ liệu cao độ, theo chiều di chuyển.</li>}
            {classified != null && <li>Dữ liệu phân loại vùng núi phủ {percent.format(classified)} tuyến.</li>}
            {surfaceMissing != null && route.length_m > 0 && <li>
              Mặt đường từ OpenStreetMap phủ {percent.format(Math.max(0, 1 - surfaceMissing / route.length_m))} tuyến.
              {surfaces.length > 2 && " Thành phần theo chiều dài tuyến gồm " + surfaces.map(surfaceText).join(", ") + "."}
            </li>}
          </ul>
        </details>
      )}
    </section>
  );
}

export function RoutingPanel({
  target,
  routing,
  stale,
  candidates = [],
  onReplay,
  checkingLive = false,
  liveError,
}: {
  target: ReleaseTarget | null;
  routing: ReturnType<typeof useRouting>;
  stale: boolean;
  candidates?: RoutingPoint[];
  onReplay?: () => void;
  checkingLive?: boolean;
  liveError?: string;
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
        {target?.live_scope_id ? <span className="routing-badge">Tuyến tạm</span>
          : simulation && <span className="routing-badge">Mô phỏng</span>}
      </div>
      {!target || stale ? (
        <div className="route-unavailable">
          <p role="status">{stale ? "Bản đánh giá đã quá hạn để tính tuyến."
            : !onReplay ? "Chọn một mốc đã công bố để tìm tuyến."
            : checkingLive ? "Đang kiểm tra dữ liệu định tuyến Live…"
            : liveError ? "Chưa kết nối được dữ liệu định tuyến Live."
            : "Chưa có đánh giá Live còn hiệu lực để tính tuyến."}</p>
          {onReplay && <button type="button" className="route-submit" onClick={onReplay}>
            Xem tuyến theo mốc hồi cứu
          </button>}
        </div>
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
            const point = from ? origin : destination;
            const label = from ? "Điểm đi" : "Điểm đến";
            const picking = pickSide === side;
            const action = from ? "Chọn điểm đi trên bản đồ" : "Chọn điểm đến trên bản đồ";
            const listed = [...(from ? origins : destinations), ...candidates.filter(item =>
              item.point_type === (from ? "settlement" : "facility"))];
            return (
              <div key={side} className="route-stop-group">
                <div className="route-stop"><button
                  className="route-stop-picker"
                  type="button"
                  aria-label={action}
                  disabled={loadingPoints}
                  aria-pressed={picking}
                  onClick={() => setPickSide(picking ? null : side)}
                >
                  <span className={"route-field-mark route-field-" + side}>{from ? "A" : "B"}</span>
                  <span className="route-stop-name"><small>{label}</small>
                    <strong>{point?.name ?? "Chọn trên bản đồ"}</strong>
                  </span>
                  {picking ? <X size={18} /> : <MapPin size={18} />}
                </button>
                {point && <button className="route-stop-clear" type="button" aria-label={"Xóa " + label.toLowerCase()}
                                  onClick={() => changePoint(side, "")}><X size={16} /></button>}
                </div>
                <StopList label={label} points={listed} point={point} disabled={loadingPoints} choose={id => {
                  const entry = candidates.find(item => item.access_point_id === id);
                  if (entry?.coordinates) {
                    const [longitude, latitude] = entry.coordinates;
                    changePoint(side, { longitude, latitude }, entry.name);
                  } else changePoint(side, id);
                }} />
              </div>
            );
          })}
          <p className="muted" role="status">
            {pickSide
              ? "Ghim vị trí bất kỳ trong vùng định tuyến hoặc chọn một chấm. Rê chuột hay dùng phím Tab để hiện tên."
              : "Chọn điểm theo tên trong danh sách hoặc ghim trên bản đồ."}
          </p>
          {result?.pins && Object.keys(result.pins).length > 0 && (
            <p className="muted">
              Ghim đã nối vào đường.{" "}
              {(["origin", "destination"] as const).map((side) => {
                const hit = result.pins?.[side];
                return hit
                  ? (side === "origin" ? "A" : "B") + " cách điểm nối " + formatDistance(hit.distance_m) + " theo đường thẳng. "
                  : "";
              })}
              Nét đứt đánh dấu khoảng nối chưa kiểm chứng. Chiều dài tuyến và ETA tính từ điểm đã ghép trên mạng đường.
            </p>
          )}
          <label>
            <span>Cách chọn tuyến</span>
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
            <select disabled={isPreview(target) || !!target.simulation_id} value={isPreview(target) ? 0 : lookahead}
              onChange={(event) => changePolicy(strict, Number(event.target.value))}>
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
            <>
              <p className="muted" role="status">Chưa tìm thấy tuyến phù hợp với chính sách và dữ liệu ở mốc này.</p>
              {strict && !!result.excluded_baseline_segments?.length && <details className="route-exclusions">
                <summary>Lý do loại đoạn trên tuyến đối chứng ({result.excluded_baseline_segments.length} chiều)</summary>
                <ul>{result.excluded_baseline_segments.map(({ road_edge_id, direction, reasons }) => (
                  <li key={`${road_edge_id}:${direction}`}>
                    <strong title={road_edge_id}>Đoạn {road_edge_id.slice(-12)} · {direction === "forward" ? "Chiều thuận" : "Chiều ngược"}</strong>
                    {reasons.map(({ target_time, code, basin_ids }) => <p key={`${target_time}:${code}`}>
                      {exclusionReasons[code] ?? code} · {exclusionClock.format(new Date(target_time))} UTC+7
                      {!!basin_ids.length && ` · Lưu vực ${basin_ids.join(", ")}`}
                    </p>)}
                  </li>
                ))}</ul>
              </details>}
            </>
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
            <>
              <RouteSummary route={result.risk_aware} label="Tuyến chính" kind="main" routing={routing} />
              <p className="muted">Ưu tiên ít đường qua vùng cần rà soát nhất, rồi ít đường qua vùng cảnh báo nhất. Nếu hai tuyến phơi nhiễm như nhau và có ETA, ưu tiên ETA thấp hơn.</p>
            </>
          )}
          {result?.risk_aware && result.detour && !result.alternative &&
            <DetourReason main={result.risk_aware} detour={result.detour} />}
          {backup && (
            <RouteSummary
              route={backup}
              label={result?.alternative ? "Tuyến ít dốc hơn" : "Tuyến vòng"}
              kind="alternative"
              routing={routing}
            />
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
              {result.main_matches_baseline
                ? "Tuyến chính trùng với tuyến ngắn nhất theo quãng đường ở mốc này."
                : result.risk_aware.length_m === result.baseline.length_m
                ? "Hai tuyến có cùng chiều dài. Tuyến đối chứng tối ưu quãng đường."
                : "Tuyến chính " +
                  (result.risk_aware.length_m > result.baseline.length_m ? "dài hơn " : "ngắn hơn ") +
                  formatDistance(Math.abs(result.risk_aware.length_m - result.baseline.length_m)) +
                  " so với đối chứng."}
            </p>
          )}
          {result?.risk_aware && !backup && (
            <div className="route-summary" role="status">
              <div>
                <strong>Chưa tìm được tuyến thay thế cho mốc này.</strong>
                {result.alternative_reason && <p>{terrainReasons[result.alternative_reason]}</p>}
              </div>
            </div>
          )}
          {result && <RouteGraph result={result} />}
        </form>
      )}
    </section>
  );
}
