export type DashboardTheme = "dark" | "light" | "system";

const storageKey = "floodlakekg.dashboard.theme";

export function readDashboardTheme(): DashboardTheme {
  try {
    const saved = window.localStorage.getItem(storageKey);
    if (saved === "light" || saved === "system") return saved;
  } catch {
    // The dashboard remains usable when browser storage is disabled.
  }
  return "dark";
}

export function applyDashboardTheme(theme: DashboardTheme) {
  document.documentElement.dataset.theme = theme;
}

export function saveDashboardTheme(theme: DashboardTheme) {
  applyDashboardTheme(theme);
  try {
    window.localStorage.setItem(storageKey, theme);
  } catch {
    // Apply the preference for this page even if it cannot be saved.
  }
}

export function themeTextColor(color: string) {
  return `light-dark(color-mix(in srgb, ${color}, var(--ink) 58%), ${color})`;
}
