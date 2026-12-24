import { defineConfig } from "@playwright/test";

const PORT = 4173;

export default defineConfig({
  testDir: "tests",
  forbidOnly: !!process.env["CI"],
  reporter: "list",
  use: { baseURL: `http://localhost:${PORT}/tributary/` },
  projects: [{ name: "chromium", use: { browserName: "chromium" } }],
  // The built site, under the path GitHub Pages serves it from.
  webServer: {
    command: `npx vite preview --strictPort --port ${PORT} --base /tributary/`,
    url: `http://localhost:${PORT}/tributary/`,
    reuseExistingServer: false,
  },
});
