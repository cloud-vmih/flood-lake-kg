import { defineConfig } from "@playwright/test";

const baseURL = process.env.DASHBOARD_TEST_URL || "http://127.0.0.1:5176";
export default defineConfig({
  testDir: "./tests",
  use: {
    baseURL,
    trace: process.env.DASHBOARD_DATA_SMOKE === "1" ? "off" : "retain-on-failure",
    launchOptions: {
      executablePath: process.env.DASHBOARD_CHROME,
      args: ["--use-gl=angle", "--use-angle=swiftshader", "--enable-unsafe-swiftshader"],
    },
  },
  webServer: process.env.DASHBOARD_TEST_URL ? undefined : {
    command: "VITE_DASHBOARD_TEST_ACCESS=true npm run dev -- --port 5176 --strictPort",
    url: baseURL,
    reuseExistingServer: !process.env.CI,
  },
});
