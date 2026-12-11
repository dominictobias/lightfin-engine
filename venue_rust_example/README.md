# Rust venue examples

The gateway crosses two BTC/USD orders, prints both committed placement
receipts, and reads the public trade and private account events. It uses the
Rust SDK's append-only command WAL, which syncs requests before sending and
persists receipts before returning them.

## Run the gateway

Start the engine from `lightfin_engine/`.

```sh
cargo run --release -p lightfin-server -- \
  --config config/venue.example.toml --data-dir ./data/rust-venue-example \
  --bind 127.0.0.1:9000 --market-data 127.0.0.1:9101 \
  --private-data 127.0.0.1:9102
```

In a second terminal, run the gateway from `venue_rust_example/`.

```sh
cargo run --release -- --command-log venue.wal
```

The example config authorizes gateway IDs 7 and 8 from loopback. Reserve those
IDs for the demo. Pass comma-separated addresses to `--engine` for a cluster.
Keep the gateway WAL with its engine history. Rerunning the example against
the same WAL returns the saved receipts. Live feed events are published when
the trade first commits. [Gateway permissions](../lightfin_engine/docs/protocol.md#gateway-permissions)

## Recover the venue ledger

On Unix, run the standalone Rust embedder from `lightfin_engine/`. It serves
committed replay over a Unix socket and uses the same UDP ports as the gateway
demo. Stop the preceding engine first and use a separate engine history.

```sh
demo=$(mktemp -d /tmp/lightfin-recovery.XXXXXX)
printf '%s\n' "$demo"
cargo run --release -p lightfin-transport --example venue_recovery -- \
  "$demo/wal" "$demo/recovery.sock"
```

Set `demo` to the printed directory in a second terminal and run this from
`venue_rust_example/`.

```sh
cargo run --release --bin venue-ledger -- \
  --recovery-socket "$demo/recovery.sock" --projection "$demo/ledger.redb" \
  --command-log "$demo/venue.wal"
```

The gateway reserves demo collateral in redb before submitting either order.
The SDK WAL retains both exact requests and their receipts. Keep both files
with the engine history. The ledger replays from a saved cursor at
startup, follows the private feed, and recovers after a packet gap, new epoch,
or idle receive. Each complete engine record and its cursor advance commit
together. If the replay cursor has expired, the gateway requires a reconciled
venue checkpoint or retained execution archive.

After the fill, the seller has 0.999 BTC and 30 USD. The buyer has 0.001 BTC
and 970 USD. Run the ledger command again with the same files to exercise
restart and idempotent retry. [Private account state plane](../lightfin_engine/docs/protocol.md#private-account-state-plane)
