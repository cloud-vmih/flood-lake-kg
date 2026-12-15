import { BarChart } from "echarts/charts";
import { GridComponent, TooltipComponent } from "echarts/components";
import { init, use } from "echarts/core";
import { CanvasRenderer } from "echarts/renderers";
import { useEffect, useRef } from "react";

use([BarChart, GridComponent, TooltipComponent, CanvasRenderer]);

const clock = new Intl.DateTimeFormat("vi-VN", {
  timeZone: "Asia/Ho_Chi_Minh", hour: "2-digit", minute: "2-digit", hourCycle: "h23",
});

export default function ReplayChart({ times, readings, selected, onSelect }: {
  times: string[];
  readings: Array<{ name: string; color: string; values: (number | null)[] }>;
  selected: number;
  onSelect: (index: number) => void;
}) {
  const root = useRef<HTMLDivElement>(null);
  const onClick = useRef(onSelect);
  onClick.current = onSelect;
  useEffect(() => {
    if (!root.current) return;
    const chart = init(root.current, undefined, { renderer: "canvas" });
    chart.setOption({
      animation: false,
      grid: { left: 48, right: 12, top: 15, bottom: 35 },
      tooltip: { trigger: "axis", valueFormatter: (value: unknown) => value == null ? "Thiếu dữ liệu" : String(value) + " mm" },
      xAxis: {
        type: "category", data: times, axisLabel: { color: "#9eb2be", formatter: (value: string) => clock.format(new Date(value)) },
      },
      yAxis: { type: "value", name: "mm", min: 0, axisLabel: { color: "#9eb2be" },
        splitLine: { lineStyle: { color: "#263b47" } } },
      series: readings.map(({ name, color, values }) => ({
        name, type: "bar", barMaxWidth: 22, itemStyle: { color },
        data: values.map((value, index) => value === null ? null : {
          value, itemStyle: index === selected ? { borderColor: "#ecf8ff", borderWidth: 1 } : {},
        }),
      })),
    });
    chart.on("click", (event) => {
      if (typeof event.dataIndex === "number") onClick.current(event.dataIndex);
    });
    const observer = new ResizeObserver(() => chart.resize());
    observer.observe(root.current);
    return () => { observer.disconnect(); chart.dispose(); };
  }, [times, readings, selected]);
  return <div ref={root} className="replay-chart" aria-label="Cột mưa, mưa dư và runoff theo từng mốc" />;
}
