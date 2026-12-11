#!/usr/bin/env bash
set -euo pipefail

engine=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
target=${CARGO_TARGET_DIR:-"$engine/target"}
if [[ $target != /* ]]; then
    target="$PWD/$target"
fi

(
    cd -- "$engine"
    cargo build --locked --release \
        --target-dir "$target" --bin lightfin --bin venue-rust-example
)

mkdir -p "$engine/data"
run=$(mktemp -d "$engine/data/quickstart.XXXXXX")
printf 'Demo data and logs: %s\n' "$run"

RUST_LOG=info "$target/release/lightfin" \
    --config "$engine/config/venue.example.toml" --data-dir "$run/engine" \
    --bind 127.0.0.1:9000 --market-data 127.0.0.1:9101 --private-data 127.0.0.1:9102 \
    >"$run/engine.log" 2>&1 &
server_pid=$!

stop_engine() {
    kill "$server_pid" 2>/dev/null || true
    wait "$server_pid" 2>/dev/null || true
}
trap stop_engine EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# Wait for this engine to bind its socket before sending any demo commands.
ready=false
for _ in {1..100}; do
    if grep -Fq 'command plane ready' "$run/engine.log"; then
        ready=true
        break
    fi
    if ! kill -0 "$server_pid" 2>/dev/null; then
        break
    fi
    sleep 0.1
done
if [[ $ready == false ]] || ! kill -0 "$server_pid" 2>/dev/null; then
    cat "$run/engine.log" >&2
    printf 'The demo engine failed to start. See the engine log above.\n' >&2
    exit 1
fi

"$target/release/venue-rust-example" --command-log "$run/venue.wal"
