import { defineConfig } from "vite";

const useTestFixtures = process.env.VITE_DASHBOARD_TEST_ACCESS === "true";

export default defineConfig({
  plugins: useTestFixtures ? [{
    name: "dashboard-test-api-fallback",
    configureServer(server) {
      server.middlewares.use("/api/v1", (_request, response) => {
        response.writeHead(404, { "Content-Type": "application/json" });
        response.end(JSON.stringify({ status: "UNAVAILABLE" }));
      });
    },
  }] : [],
  server: {
    host: "127.0.0.1",
    proxy: useTestFixtures ? undefined : {
      "/api/v1/simulations": process.env.DASHBOARD_SIMULATION_API_URL || "http://127.0.0.1:8097",
      "^/api/v1/live/(points|provisional|events|session-controls|sessions(/[^/?]+)?)(\\?|$)":
        process.env.DASHBOARD_TOMORROW_API_URL || "http://127.0.0.1:8092",
      "/api": process.env.DASHBOARD_API_URL || "http://127.0.0.1:8098",
    },
  },
});
