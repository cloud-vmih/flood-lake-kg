import { BarChart, LineChart } from "echarts/charts";
import { GridComponent, MarkLineComponent, TooltipComponent } from "echarts/components";
import { init, use } from "echarts/core";
import { CanvasRenderer } from "echarts/renderers";
import { useEffect, useRef } from "react";

use([BarChart, LineChart, GridComponent, MarkLineComponent, TooltipComponent, CanvasRenderer]);

const clock = new Intl.DateTimeFormat("vi-VN", {
  timeZone: "Asia/Ho_Chi_Minh",
  hour: "2-digit",
  minute: "2-digit",
  hourCycle: "h23",
});
const stamp = new Intl.DateTimeFormat("vi-VN", {
  timeZone: "Asia/Ho_Chi_Minh",
  dateStyle: "short",
  timeStyle: "short",
});
const number = new Intl.NumberFormat("vi-VN", { maximumFractionDigits: 3 });

export default function ReplayChart({
  times,
  readings,
  selected,
  onSelect,
  unit = "mm",
  contextLabel = "Gold",
}: {
  times: string[];
  readings: Array<{
    name: string;
    color: string;
    values: (number | null)[];
    type?: "bar" | "line";
    dashed?: boolean;
  }>;
  selected: number;
  onSelect: (index: number) => void;
  unit?: string;
  contextLabel?: string;
}) {
  const root = useRef<HTMLDivElement>(null);
  const onClick = useRef(onSelect);
  onClick.current = onSelect;
  useEffect(() => {
    if (!root.current) return;
    const chart = init(root.current, undefined, { renderer: "canvas" });
    chart.setOption({
      animation: false,
      grid: { left: 5, right: 12, top: 27, bottom: 7, containLabel: true },
      tooltip: {
        trigger: "axis",
        confine: true,
        backgroundColor: "#0a1728",
        borderColor: "#385369",
        textStyle: { color: "#eef6ff", fontSize: 11 },
        formatter: (points: { dataIndex: number }[]) => {
          const index = points[0]?.dataIndex;
          if (index == null) return "";
          return [
            contextLabel + " · " + stamp.format(new Date(times[index])),
            ...readings.map(
              ({ name, values }) =>
                name +
                "  " +
                (values[index] == null ? "Thiếu dữ liệu" : number.format(values[index]) + " " + unit),
            ),
          ].join("<br>");
        },
      },
      xAxis: {
        type: "category",
        data: times,
        axisTick: { show: false },
        axisLabel: {
          fontSize: 10, color: "#a6b9cf", hideOverlap: true,
          formatter: (value: string) => clock.format(new Date(value)),
        },
      },
      yAxis: {
        type: "value",
        name: unit,
        min: 0,
        splitNumber: 4,
        nameTextStyle: { color: "#a6b9cf" },
        axisLabel: { color: "#a6b9cf", fontSize: 10 },
        splitLine: { lineStyle: { color: "#26394f" } },
      },
      series: readings.map(({ name, color, values, type, dashed }, i) => ({
        name,
        type: type ?? "bar",
        barMaxWidth: 26,
        itemStyle: { color, borderRadius: [3, 3, 0, 0] },
        symbol: "circle",
        symbolSize: 5,
        showAllSymbol: true,
        connectNulls: false,
        lineStyle: { type: dashed ? "dashed" : "solid", width: dashed ? 1 : 2 },
        markLine:
          i || selected < 0
            ? undefined
            : {
                symbol: "none",
                silent: true,
                label: { show: false },
                lineStyle: { color: "#ebf8ff", width: 1 },
                data: [{ xAxis: selected }],
              },
        data: values,
      })),
    });
    chart.on("click", (event) => {
      if (typeof event.dataIndex === "number") onClick.current(event.dataIndex);
    });
    const observer = new ResizeObserver(() => chart.resize());
    observer.observe(root.current);
    return () => {
      observer.disconnect();
      chart.dispose();
    };
  }, [times, readings, selected, unit, contextLabel]);
  return (
    <div ref={root} className="replay-chart" role="img" aria-label={readings.map((row) => row.name).join(", ")} />
  );
}
