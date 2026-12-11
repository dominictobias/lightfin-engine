import { defineConfig } from 'cf/config';

export default defineConfig({
  accountId: '69e209e6ce93057ab687ad3a01db4b64',
  worker: {
    name: 'lightfin-engine-docs',
    compatibilityDate: '2026-12-11',
    workersDev: false,
    domains: ['lightfin.io', 'www.lightfin.io'],
    assets: {
      htmlHandling: 'auto-trailing-slash',
      notFoundHandling: '404-page',
    },
  },
});
