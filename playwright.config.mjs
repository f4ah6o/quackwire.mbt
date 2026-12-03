import { defineConfig } from '@playwright/test';

export default defineConfig({
  testDir: './tests',
  timeout: 45000,
  use: {
    baseURL: 'http://127.0.0.1:4179',
    headless: true,
    viewport: { width: 1440, height: 960 },
  },
  webServer: {
    command: 'PORT=4179 node scripts/serve.mjs',
    url: 'http://127.0.0.1:4179/',
    reuseExistingServer: !process.env.CI,
    timeout: 15000,
  },
});
