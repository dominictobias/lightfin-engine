# Go venue example

This gateway uses the [Lightfin Go SDK](../sdk/go) to fund two accounts, cross a BTC/USD order and print the public trade, private fills and durable balances. The SDK owns UDP packing, generated SBE accessors, retries and leader discovery. The example uses the SDK's transactional outbox to assign sequence numbers and recover after a restart.

From the repository root, start the engine in one terminal:

```sh
cd lightfin_engine
cargo run -p lightfin-server --release -- \
  --config config/venue.example.toml --data-dir ./data \
  --bind 127.0.0.1:9000 --market-data 127.0.0.1:9101 --private-data 127.0.0.1:9102
```

In another terminal:

```sh
cd venue_go_example
go run . --engine 127.0.0.1:9000 --outbox ./venue.outbox
```

For a cluster, pass comma-separated node addresses to `--engine`. The seller finishes with 0.999 BTC and 30 USD. The buyer finishes with 0.001 BTC and 970 USD. Running it again with the same outbox and engine data returns the original committed results. A fresh engine data directory needs a fresh outbox. Reserve the example's gateway IDs 7 and 8 for this process.

On every node, authorize the gateway's source IP for IDs 7 and 8 with `trading` and `funding`. Grant `balance_read` to the source IP as well. The checked-in config grants these permissions for the local example. [Gateway permissions](../lightfin_engine/docs/protocol.md#gateway-permissions)

The default demo prints individual feed events. To maintain a durable private balance projection, run it with recovery enabled.

## Recover a private balance projection

On macOS or Linux, run the standalone Rust embedder from `lightfin_engine/`. It exposes UDP on the usual demo ports and serves snapshots and replay over a Unix socket in a private temporary directory.

```sh
demo=$(mktemp -d /tmp/lightfin-recovery.XXXXXX)
printf '%s\n' "$demo"
cargo run --release --example venue_recovery -p lightfin-transport -- \
  "$demo/wal" "$demo/recovery.sock"
```

From `venue_go_example/` in a second terminal, set `demo` to the printed directory and run the gateway. Its projected balances should match the engine balance queries. Repeat the command with the same files to exercise restart from the saved cursor and reuse the earlier order results.

```sh
go run . --recovery-socket "$demo/recovery.sock" \
  --outbox "$demo/outbox" --projection "$demo/projection"
```

The gateway opens the live socket first and bootstraps the two demo accounts at one committed WAL sequence. It replays up to 16 WAL records per request and uses the first UDP event as an anchor. It replays through that entire record before applying subsequent live records and skips UDP events already covered by the durable cursor. A packet gap or new epoch repeats the handoff. An idle socket triggers a replay check so losing the last datagram can be repaired without waiting for another packet.

For each private record, the gateway gathers all event indexes and commits the balance effects and the completed WAL cursor in one bbolt transaction. If checkpoint compaction expires the cursor, the gateway replaces the balance projection with a fresh committed snapshot and resumes replay. The projection tracks available and reserved balances. Venues that need execution history across cursor expiry must retain that history separately. Use a separate projection and outbox for each WAL history.

Run `go test ./...` from `venue_go_example/` to exercise UDP loss, epoch changes, cursor expiry, restart, and transaction rollback. The Unix socket is the reliable transport chosen for this example. An embedder can serve the same committed snapshot and replay contract over its chosen transport. [Wire and recovery contract](../lightfin_engine/docs/protocol.md)
