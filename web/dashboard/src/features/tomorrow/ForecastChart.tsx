import { BarChart } from "echarts/charts";
import { GridComponent, TooltipComponent } from "echarts/components";
import { init, use } from "echarts/core";
import { CanvasRenderer } from "echarts/renderers";
import { useEffect, useRef } from "react";

use([BarChart, GridComponent, TooltipComponent, CanvasRenderer]);

const clock = new Intl.DateTimeFormat("vi-VN", {
  timeZone: "Asia/Ho_Chi_Minh", hour: "2-digit", minute: "2-digit", hourCycle: "h23",
});
const number = new Intl.NumberFormat("vi-VN", { maximumFractionDigits: 3 });

export default function ForecastChart({ forecast }: {
  forecast: {
    provisional_id: string;
    retrieved_at: string;
    forecast: { valid_start: string; rain_rate_mm_h: number | null }[];
  };
}) {
  const root = useRef<HTMLDivElement>(null);
  useEffect(() => {
    const element = root.current;
    if (!element) return;
    const rows = forecast.forecast;
    const chart = init(element, undefined, { renderer: "canvas" });
    chart.setOption({
      animation: false,
      grid: { left: 52, right: 15, top: 25, bottom: 26 },
      tooltip: {
        trigger: "axis",
        valueFormatter: (value: unknown) => typeof value === "number" ? number.format(value) + " mm/h" : "Thiếu dữ liệu",
      },
      xAxis: { type: "category", data: rows.map((row) => clock.format(new Date(row.valid_start))),
        axisLabel: { color: "#9eb2be", hideOverlap: true } },
      yAxis: { type: "value", name: "mm/h", min: 0, minInterval: 0.1,
        axisLabel: { color: "#9eb2be" }, splitLine: { lineStyle: { color: "#263b47" } } },
      series: [{ type: "bar", data: rows.map((row) => row.rain_rate_mm_h),
        barMaxWidth: 14, barMinHeight: 2, itemStyle: { color: "#45c9c1" } }],
    });
    let active = true;
    requestAnimationFrame(() => requestAnimationFrame(() => {
      if (!active || document.visibilityState !== "visible" || !element.clientWidth) return;
      performance.clearMarks("live-forecast-rendered");
      performance.mark("live-forecast-rendered", { detail: {
        provisional_id: forecast.provisional_id,
        response_to_render_ms: Date.now() - Date.parse(forecast.retrieved_at),
      } });
    }));
    const observer = new ResizeObserver(() => chart.resize());
    observer.observe(element);
    return () => { active = false; observer.disconnect(); chart.dispose(); };
  }, [forecast]);
  return <div ref={root} className="point-forecast-chart" role="img" aria-label="Cường độ mưa dự báo theo phút" />;
}
