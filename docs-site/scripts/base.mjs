// A rooted path keeps links valid both on a dedicated domain and on GitHub Pages.
const path = process.env.DOCS_BASE_PATH ?? '/';
if (!/^\/(?:[A-Za-z0-9_-]+\/)*[A-Za-z0-9_-]*$/.test(path)) {
  throw new Error('DOCS_BASE_PATH must be a rooted URL path such as /lightfin-engine/.');
}
export const base = path.endsWith('/') ? path : `${path}/`;
