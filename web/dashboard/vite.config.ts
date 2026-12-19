import { defineConfig } from "vite";

export default defineConfig({
  server: {
    host: "127.0.0.1",
    proxy: {
      "/api/v1/simulations": process.env.DASHBOARD_SIMULATION_API_URL || "http://127.0.0.1:8097",
      "^/api/v1/live/(points|provisional|events|session-controls|sessions(/[^/?]+)?)(\\?|$)":
        process.env.DASHBOARD_TOMORROW_API_URL || "http://127.0.0.1:8092",
      "/api": process.env.DASHBOARD_API_URL || "http://127.0.0.1:8098",
    },
  },
});
