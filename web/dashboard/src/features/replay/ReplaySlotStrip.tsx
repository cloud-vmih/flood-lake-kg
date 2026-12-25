import { useLayoutEffect, useRef } from "react";

const hour = new Intl.DateTimeFormat("vi-VN", {
  timeZone: "Asia/Ho_Chi_Minh", hour: "2-digit", minute: "2-digit", hourCycle: "h23",
});
const day = new Intl.DateTimeFormat("vi-VN", {
  timeZone: "Asia/Ho_Chi_Minh", day: "2-digit", month: "2-digit",
});

function dateLabel(date: Date) {
  const parts = day.formatToParts(date);
  return parts.find(part => part.type === "day")!.value + "/" +
    parts.find(part => part.type === "month")!.value;
}

export function ReplaySlotStrip({ slots, selected, onSelect, localTime, label }: {
  slots: { index: number; time: string; missing?: string }[];
  selected: number;
  onSelect: (index: number) => void;
  localTime: (stamp: string) => string;
  label: string;
}) {
  const strip = useRef<HTMLDivElement>(null);
  useLayoutEffect(() => {
    const row = strip.current;
    if (!row) return;
    function reveal() {
      const button = row?.querySelector<HTMLButtonElement>('[aria-pressed="true"]');
      if (!row || !button) return;
      if (button.offsetLeft < row.scrollLeft ||
          button.offsetLeft + button.offsetWidth > row.scrollLeft + row.clientWidth) {
        row.scrollLeft = button.offsetLeft - (row.clientWidth - button.offsetWidth) / 2;
      }
    }
    reveal();
    const observer = new ResizeObserver(reveal);
    observer.observe(row);
    return () => observer.disconnect();
  }, [selected, slots.length]);

  return <div className="plot-slots" role="group" aria-label={label} ref={strip}>
    {slots.map(({ index, time, missing }, i) => {
      const date = new Date(time);
      const label = dateLabel(date);
      const showDate = i === 0 || label !== dateLabel(new Date(slots[i - 1].time));
      const title = localTime(time) + (missing ? " · " + missing : "");
      return <button key={index} type="button" aria-pressed={index === selected}
        title={title} aria-label={title} onClick={() => onSelect(index)}>
        <span>{hour.format(date)}{missing && " · —"}</span>
        {showDate && <small aria-hidden="true">{label}</small>}
      </button>;
    })}
  </div>;
}
