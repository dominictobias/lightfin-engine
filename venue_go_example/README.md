# Go venue example

This gateway submits two BTC/USD orders through the Lightfin Go SDK. It
prints the public trade, private execution and committed placement outcomes.
The basic mode uses the SDK's durable command log to persist commands and recover receipts.

Start Lightfin from `lightfin_engine/`.

```sh
cargo run -p lightfin-server --release -- \
  --config config/venue.example.toml --data-dir ./data \
  --bind 127.0.0.1:9000 --market-data 127.0.0.1:9101 --private-data 127.0.0.1:9102
```

Run the gateway from `venue_go_example/`.

```sh
go run . --engine 127.0.0.1:9000 --command-log ./venue.outbox
```

For a cluster, pass comma-separated node addresses to `--engine`. The
checked-in config grants `trading` for local gateway IDs 7 and 8. Reserve
those IDs for this process. Reusing the command log against the same WAL history
recovers the original receipts. [Gateway permissions](../lightfin_engine/docs/protocol.md#gateway-permissions)

## Recover the venue ledger

Start the standalone Rust embedder from `lightfin_engine/`. It serves WAL
replay over a Unix socket and uses the same UDP ports as the basic demo.
Use a separate WAL history for this example.

```sh
demo=$(mktemp -d /tmp/lightfin-recovery.XXXXXX)
printf '%s\n' "$demo"
cargo run --release --example venue_recovery -p lightfin-transport -- \
  "$demo/wal" "$demo/recovery.sock"
```

Set `demo` to the printed directory in a second terminal and run the gateway
from `venue_go_example/`.

```sh
go run . --recovery-socket "$demo/recovery.sock" --projection "$demo/ledger"
```

The venue seeds the demo accounts, reserves the funds and stores both exact
outgoing commands in one bbolt transaction before the first send. It
submits those saved commands with `Exchange`. Once the committed execution
has been posted, the seller has 0.999 BTC and 30 USD and the buyer has
0.001 BTC and 970 USD. Run the same command again with the same files to
exercise restart and retry.

The gateway starts with its own durable cursor and replays up to 16 WAL
records per request. It buffers live events until replay covers the first
live record. It applies each complete record and its cursor together. A
packet gap, new epoch or idle timeout triggers replay. If compaction has
expired the cursor, the gateway stops. A reconciled venue checkpoint or
retained executions are needed to bridge the missing records.

Run `go test ./...` to exercise UDP loss, epoch changes, cursor expiry,
restart and transaction rollback. [Wire and recovery contract](../lightfin_engine/docs/protocol.md)
