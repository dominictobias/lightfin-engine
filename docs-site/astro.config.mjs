import { defineConfig } from 'astro/config';
import starlight from '@astrojs/starlight';
import { base } from './scripts/base.mjs';

export default defineConfig({
  site: process.env.DOCS_SITE ?? 'https://lightfin.io',
  base,
  trailingSlash: 'always',
  devToolbar: { enabled: false },
  integrations: [
    starlight({
      title: 'Lightfin',
      description: 'Build a trading venue with the Lightfin matching engine.',
      favicon: '/fin.svg',
      social: [{ icon: 'github', label: 'GitHub', href: 'https://github.com/dominictobias/lightfin-engine' }],
      customCss: ['./src/styles/guides.css'],
      components: { SiteTitle: './src/components/SiteTitle.astro' },
      sidebar: [
        { label: 'Start here', items: ['guides/quickstart', 'guides/rust-sdk'] },
        { label: 'Understand the engine', items: ['concepts/architecture', 'concepts/orders', 'concepts/venue-integration'] },
        { label: 'Operate Lightfin', items: ['operations/deploy', 'operations/admin-getting-started', 'operations/recovery', 'operations/performance'] },
        { label: 'Reference', items: ['reference/protocol', { label: 'Rust API', link: '/api/lightfin_venue_sdk/index.html' }] },
      ],
    }),
  ],
});
