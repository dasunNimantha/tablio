import { defineConfig } from "@playwright/test";

export default defineConfig({
  testDir: "e2e",
  timeout: 30_000,
  retries: 1,
  // Tests are independent, so spread them per test, not per file. CI
  // runners have 4 cores; Playwright would otherwise use only half.
  fullyParallel: true,
  workers: process.env.CI ? 4 : undefined,
  use: {
    baseURL: "http://localhost:1420",
    headless: true,
    viewport: { width: 1920, height: 1080 },
    screenshot: "only-on-failure",
  },
  webServer: {
    // CI tests the production build (`npm run build` first); local runs keep
    // the dev server so changes show up without rebuilding.
    command: process.env.E2E_PREVIEW ? "npx vite preview --port 1420 --strictPort" : "npm run dev",
    url: "http://localhost:1420",
    reuseExistingServer: !process.env.CI,
    timeout: 15_000,
  },
  projects: [
    {
      name: "chromium",
      use: { browserName: "chromium" },
    },
    {
      // macOS ships WebKit. Only the layout checks run here: the rest of
      // the suite is engine-neutral and runs once, in Chromium.
      name: "webkit",
      use: { browserName: "webkit" },
      testMatch: /(zoom-layout|_zoom_diag)\.spec\.ts/,
    },
  ],
});
