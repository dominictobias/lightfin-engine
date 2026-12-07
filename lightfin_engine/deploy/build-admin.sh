#!/usr/bin/env bash
set -euo pipefail

cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."
bun install --cwd crates/admin/ui --frozen-lockfile
bun run --cwd crates/admin/ui build
cargo build --locked --release -p lightfin-admin
