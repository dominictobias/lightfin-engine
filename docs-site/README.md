# Lightfin documentation site

The landing page lives in `src/pages/index.astro`. Starlight renders the Markdown and MDX guides in `src/content/docs/`. Expressive Code highlights Rust and other fenced code blocks at build time. For flowcharts, use `FlowDiagram.astro` in MDX with Mermaid source and descriptive alt text. It renders a static SVG during the build.

## Run locally

From `docs-site/`, with Bun, a supported Node.js version (22.23.4+, 24.22.0+, or 26.12.0+ within those release lines), and a current Rust toolchain on your `PATH`:

```sh
bun install --frozen-lockfile
bun run dev
```

The dev server builds the Rust reference on startup. If you edit SDK comments while it runs, regenerate the reference with `bun run api` and reload the page. Search the guides in the production preview, where the Pagefind index is available.

## Build and publish

```sh
bun run build
bun run preview
```

The production build uses `https://lightfin.io` as its canonical origin. Set `DOCS_SITE` to override it for another host. For a site served under a prefix, build with `DOCS_BASE_PATH=/lightfin-engine/ bun run build` and use the same base path for `bun run preview`.

The build runs stable rustdoc with all SDK features, including the wire protocol and generated SBE types exposed by the SDK. It copies API HTML and assets to `/api/` in the same site, with a matching stylesheet and a link back to the SDK guide. Starlight search covers the guides. Rustdoc provides its own symbol search.

Use `//!` for crate and module introductions and `///` for public items. Use intra-doc links such as <code>[Client::exchange]</code> and Rust example fences. From `lightfin_engine/`, run `cargo test -p lightfin-venue-sdk --doc` to compile runnable and `no_run` documentation examples.

## Deploy to Cloudflare

The [Deploy docs workflow](../.github/workflows/deploy-docs.yml) builds the site and publishes `dist/` as static assets on the `lightfin-engine-docs` Worker. Configure the repository secret `CLOUDFLARE_API_TOKEN` with Workers Scripts write access on the account and Workers Routes write access on the `lightfin.io` zone.

For the first cutover, deploy the chart site to `chart.lightfin.io` before running the engine workflow. This releases `lightfin.io` and `www.lightfin.io` from the chart Worker so the engine Worker can attach them.

```sh
bun run build
bun run deploy --dry-run
bun run deploy
```

The last command needs a Cloudflare login or `CLOUDFLARE_API_TOKEN` in the environment.

## Branding

The engine and chart sites share the [Lightfin logo](src/assets/fin.svg) and [favicon](public/fin.svg). The engine uses periwinkle accents and a [rising SignalWave banner](src/components/SignalWave.astro).
