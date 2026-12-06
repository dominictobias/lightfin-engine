import { defineConfig } from '@playwright/test'

const baseURL = 'http://127.0.0.1:4173'

export default defineConfig({
  testDir: './tests',
  fullyParallel: true,
  use: { baseURL, browserName: 'chromium', trace: 'retain-on-failure' },
  webServer: {
    command:
      'bun run build && bun run vite preview --host 127.0.0.1 --port 4173 --strictPort',
    url: baseURL,
  },
})
