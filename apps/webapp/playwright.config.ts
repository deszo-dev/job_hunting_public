import { defineConfig } from "@playwright/test";
export default defineConfig({
  testDir: "e2e",
  outputDir: "../../target/playwright",
  timeout: 60000,
  workers: 1,
});
