import { spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { cpSync, mkdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { base } from './base.mjs';

const site = fileURLToPath(new URL('../', import.meta.url));
const workspace = fileURLToPath(new URL('../../lightfin_engine/', import.meta.url));
const target = join(site, '.cache', 'rustdoc');
const css = join(site, 'src', 'styles', 'rustdoc.css');
const output = join(site, 'public', 'api');
const nav = `<nav class="lightfin-doc-nav" aria-label="Lightfin documentation"><a href="${base}">Lightfin</a> <a href="${base}guides/rust-sdk/">Rust SDK guide</a></nav>\n`;
// Change the rustdoc flags when the header or CSS changes so Cargo rebuilds the HTML.
const revision = createHash('sha256').update(nav).update(readFileSync(css)).digest('hex').slice(0, 12);
const header = join(target, `lightfin-nav-${revision}.html`);

mkdirSync(target, { recursive: true });
writeFileSync(header, nav);
const rustdocFlags = ['--extend-css', css, '--html-before-content', header];
const result = spawnSync('cargo', [
  'doc', '--locked', '--no-deps', '--all-features', '--target-dir', target,
  '-p', 'lightfin-venue-sdk', '-p', 'lightfin-protocol', '-p', 'lightfin_sbe',
], {
  cwd: workspace,
  stdio: 'inherit',
  env: { ...process.env, CARGO_ENCODED_RUSTDOCFLAGS: rustdocFlags.join('\x1f') },
});
if (result.error) throw result.error;
if (result.status !== 0) process.exit(result.status ?? 1);

rmSync(output, { recursive: true, force: true });
cpSync(join(target, 'doc'), output, { recursive: true });
