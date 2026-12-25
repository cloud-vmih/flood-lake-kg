export const rainMissing = "#788793";
export const rainColors = ["#cbd2d9", "#9beda9", "#78e2f5", "#30b7f0", "#1669c5", "#6c3ac0", "#b32386", "#dc4b42"];

const windows: Record<number, number[]> = {
  1: [0, 0, 0.1, 0.5, 1, 5, 15, 30],
  3: [0, 0, 0.1, 0.5, 1, 10, 25, 50],
  6: [0, 0, 0.1, 0.5, 1, 15, 40, 80],
};

export function rainStops(hours: number) {
  return windows[hours] ?? windows[1];
}

export function rainBandLabel(index: number, stops: number[], format: (value: number) => string) {
  if (index === 0) return "0";
  if (index === 1) return ">0–<" + format(stops[index + 1]);
  if (index === stops.length - 1) return "≥" + format(stops[index]);
  return format(stops[index]) + "–<" + format(stops[index + 1]);
}
