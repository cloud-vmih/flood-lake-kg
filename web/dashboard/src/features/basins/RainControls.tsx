export type RainMode = "off" | "observed" | "forecast";

export function RainControls({ mode, setMode, live, history, hours, setHours, step, setStep, source, setSource, specialist,
                               compare, setCompare, showRisk }: {
  mode: RainMode;
  showRisk: boolean;
  setMode: (value: RainMode) => void;
  live: boolean;
  history: boolean;
  hours: number;
  setHours: (value: number) => void;
  step: number;
  setStep: (value: number) => void;
  source: string;
  setSource: (value: string) => void;
  specialist: boolean;
  compare: string;
  setCompare: (source: string) => void;
}) {
  const forecast = mode === "forecast";
  return <div className="role-nav rain-controls" role="group" aria-label="Bản đồ mưa">
    <button type="button" aria-pressed={mode === "off" && showRisk} onClick={() => setMode("off")}>Nguy cơ</button>
    <button type="button" aria-pressed={mode === "observed"} onClick={() => setMode("observed")}>Mưa đã qua</button>
    {live && !history && <button type="button" aria-pressed={forecast} onClick={() => setMode("forecast")}>Mưa dự báo</button>}
    {mode !== "off" && <>
      <label>Cửa sổ mưa <select value={hours} onChange={event => setHours(Number(event.target.value))}>
        {[1, 3, 6].map(hours => <option key={hours} value={hours}>{hours} giờ</option>)}
      </select></label>
      {live && !history && <label>Giờ bản đồ mưa <select value={step} onChange={event => setStep(Number(event.target.value))}>
        <option value={0}>{forecast ? "Giờ tới có dữ liệu" : "Mốc mới nhất có dữ liệu"}</option>
        {Array.from({ length: 12 }, (_, index) => index + 1).map(hour =>
          <option key={hour} value={hour}>{forecast ? `+${hour} giờ` : `${hour} giờ trước`}</option>)}
      </select></label>}
      {specialist && mode === "observed" && live && <label>Nguồn bản đồ mưa
        <select value={source} onChange={event => setSource(event.target.value)}>
          <option value="rain">Tự chọn theo dữ liệu</option>
          {!history && <><option value="gsmap_now">GSMaP NOW</option><option value="pdir_now">PDIR‑Now</option></>}
          {history && <><option value="gsmap_standard">GSMaP Standard</option><option value="era5_rain">ERA5-Land</option></>}
        </select>
      </label>}
      {specialist && mode === "observed" && live && <label>Nguồn đối chiếu
        <select value={compare} onChange={event => setCompare(event.target.value)}>
          <option value="">Chọn nguồn thứ hai</option>
          {!history && <><option value="gsmap_now">GSMaP NOW</option><option value="pdir_now">PDIR‑Now</option></>}
          {history && <><option value="gsmap_standard">GSMaP Standard</option><option value="era5_rain">ERA5-Land</option></>}
        </select>
      </label>}
    </>}
  </div>;
}
