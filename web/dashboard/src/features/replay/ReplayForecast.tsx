import { lazy, Suspense, useEffect, useRef, useState } from "react";
import {
  loadReplayForecast, type ForecastAvailability, type ReplayBasinForecast, type ReplayBasinSeries,
} from "../../api/client";
import { ReplaySlotStrip } from "./ReplaySlotStrip";

const Chart = lazy(() => import("./ReplayChart"));
const number = new Intl.NumberFormat("vi-VN", { maximumFractionDigits: 3 });
const models = { ifs: "Mưa IFS", gfs: "Runoff GFS" } as const;
type Source = keyof typeof models;
const reasons: Record<string, string> = {
  NO_REFERENCE: "Chưa có ngưỡng tham chiếu phù hợp",
  BASIN_VERSION_MISMATCH: "Ngưỡng tham chiếu thuộc phiên bản lưu vực khác",
  OUT_OF_SEASON: "Ngoài mùa áp dụng ngưỡng",
};

export function useReplayForecast(run: string, basin: string, hours: number, active: boolean) {
  const [lead, setLead] = useState(3);
  const [availability, setAvailability] = useState<ForecastAvailability>("recorded");
  const [chosenSource, selectSource] = useState<Source>();
  const [revision, retry] = useState(0);
  const [result, set] = useState<{ key: string; data?: ReplayBasinForecast; error?: string }>();
  const pin = useRef<{ run: string; snapshot: string }>(undefined);
  const key = JSON.stringify([run, basin, hours, lead, availability, revision]);
  useEffect(() => {
    if (!active) return;
    const controller = new AbortController();
    const snapshot = pin.current?.run === run ? pin.current.snapshot : null;
    loadReplayForecast(run, basin, hours, lead, availability, snapshot, controller.signal)
      .then((data) => {
        if (controller.signal.aborted) return;
        if (data.weather_snapshot_id) pin.current = { run, snapshot: data.weather_snapshot_id };
        set({ key, data });
      })
      .catch((error: unknown) => {
        if (!controller.signal.aborted) set({ key, error: error instanceof Error ? error.message : "Không đọc được dự phóng." });
      });
    return () => controller.abort();
  }, [active, key, run, basin, hours, lead, availability]);

  return {
    lead, setLead, availability, setAvailability, chosenSource, selectSource,
    response: result?.key === key ? result : undefined,
    reload: () => {
      pin.current = undefined;
      retry((value) => value + 1);
    },
  };
}

export function ReplayForecast({ series, hours, selected, onSelect, onGraph, localTime, forecast }: {
  series: ReplayBasinSeries;
  hours: number;
  selected: number;
  onSelect: (index: number) => void;
  onGraph?: () => void;
  localTime: (stamp: string) => string;
  forecast: ReturnType<typeof useReplayForecast>;
}) {
  const { lead, setLead, availability, setAvailability, chosenSource, selectSource, response, reload } = forecast;
  const slots = response?.data?.slots ?? [];
  const source = chosenSource ?? "ifs";
  const focusIndex = slots.findIndex((slot) => slot.slot_index === selected);
  const focus = slots[focusIndex];
  const reading = focus?.[source];
  const previous = slots[focusIndex - 1]?.[source];
  const kg = response?.data?.kg;
  const available = slots.filter((slot) => slot[source]).length;
  const readings = [
    {
      name: source === "ifs" ? "Mưa hồi cứu" : "Runoff hồi cứu",
      color: "#42c6fc",
      type: "bar" as const,
      values: slots.map((slot) => {
        const metric = series.slots.find((item) => item.slot_index === slot.slot_index)
          ?.windows.find((window) => window.window_hours === hours);
        return (source === "ifs" ? metric?.rainfall_mm : metric?.runoff_mm) ?? null;
      }),
    },
    { name: models[source] + " dự phóng", color: "#f4b460", type: "line" as const,
      values: slots.map((slot) => slot[source]?.value_mm ?? null) },
    { name: "Ngưỡng tham chiếu", color: "#4bdfbb", type: "line" as const, dashed: true,
      values: slots.map((slot) => slot[source]?.threshold_mm ?? null) },
  ];
  return (
    <section className="replay-forecast" aria-label="Dự phóng lịch sử">
      <div className="replay-forecast-controls">
        <label>
          Tín hiệu
          <select value={source} onChange={(event) => selectSource(event.currentTarget.value === "gfs" ? "gfs" : "ifs")}>
            <option value="ifs">Mưa IFS</option>
            <option value="gfs">Runoff GFS</option>
          </select>
        </label>
        <label>
          Hạn dự báo tối thiểu
          <select value={lead} onChange={(event) => setLead(Number(event.currentTarget.value))}>
            {[1, 3, 6, 12, 24].map((hour) => <option key={hour} value={hour}>{hour} giờ trước mốc</option>)}
          </select>
        </label>
        <label>
          Giờ bản tin khả dụng
          <select value={availability} onChange={(event) =>
            setAvailability(event.currentTarget.value === "estimated" ? "estimated" : "recorded")}>
            <option value="recorded">Đã ghi nhận</option>
            <option value="estimated">Cho phép ước tính</option>
          </select>
        </label>
      </div>
      <p className="muted">
        {source === "ifs" ? "Ngưỡng mưa PDIR-Now dùng để tham chiếu IFS." : "Ngưỡng runoff GFS áp dụng cho cửa sổ 3 giờ."}{" "}
        Kết quả vượt ngưỡng là tín hiệu thử nghiệm.
      </p>
      {!response && <p role="status">Đang đọc dự phóng đã audit…</p>}
      {response?.error && <p role="alert">{response.error} <button type="button" onClick={reload}>Tải lại snapshot</button></p>}
      {response?.data && <>
        <p className="replay-forecast-availability">{models[source]} · {available}/{slots.length} mốc có bản tin</p>
        {available === 0 && (
          <p role="status">
            Thiếu bản tin {models[source]} đủ cửa sổ trước giờ chốt.{" "}
            {availability === "recorded" && <button type="button" onClick={() => setAvailability("estimated")}>Thử giờ phát hành ước tính</button>}
          </p>
        )}
        <Suspense fallback={<p role="status">Đang tải biểu đồ…</p>}>
          <Chart
            contextLabel="Hồi cứu và dự phóng"
            times={slots.map((slot) => slot.slot_time)}
            readings={readings}
            selected={focusIndex}
            onSelect={(index) => onSelect(slots[index].slot_index)}
          />
        </Suspense>
        <ReplaySlotStrip selected={selected} onSelect={onSelect} localTime={localTime} label="Các mốc dự phóng"
          slots={slots.map(slot => ({
            index: slot.slot_index, time: slot.slot_time, missing: slot[source] ? undefined : "Thiếu bản tin",
          }))} />
        {focus && <div className="replay-forecast-detail">
          <strong>Giờ hiệu lực {localTime(focus.slot_time)}</strong>
          <small>Chốt bản tin lúc {localTime(focus.cutoff)}</small>
          {reading ? <>
            <small>Lần chạy {localTime(reading.model_run_time)} · Hạn {reading.lead_hours} giờ</small>
            <small>
              {reading.availability_basis === "estimated"
                ? `Khả dụng ${localTime(reading.available_at)} · Ước tính, tải về thực tế ${localTime(reading.recorded_available_at)}`
                : `Khả dụng và ghi nhận tải về ${localTime(reading.recorded_available_at)}`}
            </small>
            <strong>
              {number.format(reading.value_mm)} mm
              {reading.threshold_mm != null && ` / ngưỡng ${number.format(reading.threshold_mm)} mm`}
            </strong>
            <span>{reading.exceeds === true ? "Vượt ngưỡng tham chiếu" : reading.exceeds === false
              ? "Dưới ngưỡng tham chiếu" : reasons[reading.status] ?? "Chưa đánh giá được ngưỡng"}</span>
            {reading.reference_version && <small>Bộ ngưỡng {reading.reference_version}</small>}
          </> : <span>Chưa có dự phóng cho giờ này.</span>}
        </div>}
        {kg && <section className="replay-forecast-detail" aria-label="Đối chiếu KG">
          <strong>Đối chiếu KG của lưu vực</strong>
          <small>Phiên bản {kg.graph_version}</small>
          {reading?.exceeds != null && kg.status === "OK" ? <>
            <span>{reading.exceeds
              ? `${number.format(kg.facilities ?? 0)} công trình · ${number.format(kg.road_edges ?? 0)} cạnh đường liên quan cần rà soát`
              : "Lưu vực dưới ngưỡng sàng lọc ở giờ này"}</span>
            {previous?.exceeds != null && previous.exceeds !== reading.exceeds
              && previous.reference_version === reading.reference_version && (
                <small>{reading.exceeds ? "Mới vượt ngưỡng so với giờ trước" : "Xuống dưới ngưỡng so với giờ trước"}</small>
              )}
          </> : <small>{kg.status === "UNAVAILABLE" ? "Chưa đọc được KG đã ghim." : "Chờ kết quả so ngưỡng cho giờ này."}</small>}
          {onGraph && <button type="button" onClick={onGraph}>Mở KG của mốc hồi cứu</button>}
        </section>}
        {response.data.weather_snapshot_id && <p className="muted">Snapshot Silver {response.data.weather_snapshot_id}</p>}
      </>}
    </section>
  );
}
