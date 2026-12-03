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

The feed goroutines print individual events. A production account projection applies all event indexes of a WAL record together and uses snapshot/replay on a gap. See the [wire and recovery contract](../lightfin_engine/docs/protocol.md).
