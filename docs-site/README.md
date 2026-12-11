# Lightfin documentation site

The landing page lives in `src/pages/index.astro`. Starlight renders the Markdown and MDX guides in `src/content/docs/`. Expressive Code highlights Rust and other fenced code blocks at build time. For flowcharts, use `FlowDiagram.astro` in MDX with Mermaid source and descriptive alt text. It renders a static SVG during the build.

## Run locally

From `docs-site/`, with Node.js 22.23.4 or newer and a current Rust toolchain on your `PATH`:

```sh
npm ci
npm run dev
```

The dev server builds the Rust reference on startup. If you edit SDK comments while it runs, regenerate the reference with `npm run api` and reload the page. Search the guides in the production preview, where the Pagefind index is available.

## Build and publish

```sh
npm run build
npm run preview
```

Publish `dist/` on a static host. Set `DOCS_SITE` to the canonical origin to generate the sitemap. For a project site served under a prefix, build with `DOCS_BASE_PATH=/lightfin-engine/ npm run build` and use the same base path for `npm run preview`. Publish the contents of `dist/` at that prefix.

The build runs stable rustdoc with all SDK features, including the wire protocol and generated SBE types exposed by the SDK. It copies API HTML and assets to `/api/` in the same site, with a matching stylesheet and a link back to the SDK guide. Starlight search covers the guides. Rustdoc provides its own symbol search.

Use `//!` for crate and module introductions and `///` for public items. Use intra-doc links such as <code>[Client::exchange]</code> and Rust example fences. From `lightfin_engine/`, run `cargo test -p lightfin-venue-sdk --doc` to compile runnable and `no_run` documentation examples.

## Landing artwork

The [flying fish engraving](src/assets/flying-fish.webp) was generated with built-in ImageGen and saved as a WebP for the site.

> Use case: ads-marketing. Create a landscape 3:2 hero illustration for Lightfin, a Rust financial matching engine, as an antique scientific engraving printed in a single deep forest-green ink (#20433a) on lightly textured warm ivory vellum (#f4edda). Depict one elegant slender Atlantic flying fish in anatomical side profile with anatomically plausible extended translucent striped pectoral fins, fast and precise, head pointing right and slightly up, tail to lower left. Finely hatched and crosshatched copperplate ink marks, one composed specimen occupying about 78% of frame width. Surround it with very delicate thin geometric drafting guides: concentric circles, dashed reference axes, sparse small registration crosses, and subtle light green horizontal squiggles suggesting fluid motion. The precision of an engineering blueprint meets a 19th-century natural history monograph. Wide margins, near-uniform light paper surface without pronounced edge vignette, meticulous but restrained. Use only a muted single ink on paper. No typography, letters, labels, numerals, words, borders, boxes, shadows, watermarks or opaque collage. Standalone artwork, no UI.
