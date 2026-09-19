import { fileURLToPath } from "node:url";
import { defineConfig, devices } from "playwright/test";

const artifactDir = fileURLToPath(new URL("../../.artifacts/renderer/", import.meta.url));

export default defineConfig({
  testDir: "./e2e",
  outputDir: `${artifactDir}/browser`,
  fullyParallel: false,
  workers: 1,
  retries: 0,
  timeout: 60_000,
  expect: { timeout: 10_000 },
  reporter: [["list"], ["json", { outputFile: `${artifactDir}/browser-report.json` }]],
  use: { baseURL: "http://127.0.0.1:4178", trace: "retain-on-failure", screenshot: "only-on-failure" },
  projects: [
    { name: "chromium", use: { ...devices["Desktop Chrome"], channel: "chrome", viewport: { width: 1280, height: 900 } } },
    { name: "webkit", use: { ...devices["Desktop Safari"], viewport: { width: 1280, height: 900 } } },
  ],
  // Build both targets first. Tests never install dependencies or trigger a build.
  webServer: { command: "bun run vite preview --host 127.0.0.1", url: "http://127.0.0.1:4178", reuseExistingServer: false },
});
