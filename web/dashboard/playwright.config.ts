import { defineConfig } from "@playwright/test";

const baseURL = process.env.DASHBOARD_TEST_URL || "http://127.0.0.1:5176";
export default defineConfig({
  testDir: "./tests",
  use: {
    baseURL,
    launchOptions: {
      executablePath: process.env.DASHBOARD_CHROME,
      args: ["--use-gl=angle", "--use-angle=swiftshader", "--enable-unsafe-swiftshader"],
    },
  },
  webServer: process.env.DASHBOARD_TEST_URL ? undefined : {
    command: "npm run dev -- --port 5176 --strictPort",
    url: baseURL,
    reuseExistingServer: !process.env.CI,
  },
});
