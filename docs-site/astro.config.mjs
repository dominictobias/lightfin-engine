import { defineConfig } from 'astro/config';
import starlight from '@astrojs/starlight';
import { base } from './scripts/base.mjs';

export default defineConfig({
  site: process.env.DOCS_SITE,
  base,
  trailingSlash: 'always',
  devToolbar: { enabled: false },
  integrations: [
    starlight({
      title: 'Lightfin',
      description: 'Build a trading venue with the Lightfin matching engine.',
      favicon: '/fin.svg',
      logo: { src: './src/assets/fin.svg', alt: '' },
      social: [{ icon: 'github', label: 'GitHub', href: 'https://github.com/dominictobias/lightfin-engine' }],
      customCss: ['./src/styles/tokens.css', './src/styles/guides.css'],
      components: { ThemeSelect: './src/components/PaperTheme.astro' },
      expressiveCode: {
        themes: ['github-light'],
        useStarlightDarkModeSwitch: false,
        styleOverrides: {
          borderRadius: '0.375rem',
          borderColor: '#cec5af',
          codeBackground: '#fbf7eb',
          frames: {
            editorActiveTabBackground: '#fbf7eb',
            terminalBackground: '#fbf7eb',
            terminalTitlebarBackground: '#eee7d4',
          },
        },
      },
      sidebar: [
        { label: 'Start here', items: ['guides/quickstart', 'guides/rust-sdk'] },
        { label: 'Understand the engine', items: ['concepts/architecture', 'concepts/orders', 'concepts/venue-integration'] },
        { label: 'Operate Lightfin', items: ['operations/deploy', 'operations/recovery', 'operations/performance'] },
        { label: 'Reference', items: ['reference/protocol', { label: 'Rust API', link: '/api/lightfin_venue_sdk/index.html' }] },
      ],
    }),
  ],
});
