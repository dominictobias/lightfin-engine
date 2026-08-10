# venue_go_example

A worked example of a **venue gateway** written in Go that drives a
[Lightfin](../lightfin_engine) engine instance over UDP.

The engine is deliberately minimal: it speaks a fixed-layout binary protocol to
a *trusted* gateway and leaves authentication, authorization, encryption, and
the public API to that gateway. This example is the gateway — it shows how to:

- encode the command plane (deposit, withdraw, place, cancel, health, balance);
- sequence commands per client and retransmit on loss (each command applies at
  most once, because the engine replays a duplicate's original durable outcome);
- consume the **public market-data feed** (trades, rests, cancels); and
- consume the **private account feed** (reservations, releases, fills, funding),
  detecting packet gaps and publisher restarts via the stream epoch.

Everything here mirrors the Rust `lightfin-protocol` crate byte for byte.

## Layout

| Path | What it is |
|------|------------|
| [`protocol/`](protocol/) | The wire codec: header, request encoders, response and feed decoders. No I/O. |
| [`gateway/`](gateway/) | A `Client` for order entry (sequencing + retransmit) and `Feed` listeners for the two streams. |
| [`main.go`](main.go) | A runnable demo: fund two accounts, rest an ask, cross it, then read balances. |

## Running it

You need two terminals: one for the engine, one for this gateway. The gateway
binds the feed sockets, and the engine must be told to publish to those exact
addresses (the engine pushes feeds to fixed destinations).

### 1. Start the engine

```sh
cd ../lightfin_engine
cargo run -p lightfin-server --release -- \
    --config config/venue.example.toml \
    --data-dir ./data \
    --bind 127.0.0.1:9000 \
    --market-data 127.0.0.1:9101 \
    --private-data 127.0.0.1:9102
```

`lightfin --help` lists every flag (checkpoint cadence, idle poll interval,
stream epoch, feed bind addresses). Ctrl-C checkpoints and exits cleanly.

### 2. Run the gateway

```sh
cd venue_go_example
go run . \
    --engine 127.0.0.1:9000 \
    --market-data-listen 127.0.0.1:9101 \
    --private-data-listen 127.0.0.1:9102
```

Against a replicated cluster, pass every node's command address, comma
separated (`--engine N1:9000,N2:9000,N3:9000`). The client sends to any node,
follows `NotLeader` redirects to the current leader, and rotates on timeout,
so it keeps working across an automatic failover without being told who leads.

Expected output (timestamps aside): a resting sell, a crossing buy that trades
against it, the matching public trade and private fills, and the settled
balances — buyer −30 USD / +0.001 BTC, seller +30 USD / −0.001 BTC.

```
seller rests 0.001 BTC ask @ 30,000 USD -> resting, filled 0 resting 0.001 (wal 3)
[market] RESTED market 1: sell 0.001 @ 30000 (order 7/10)
[market] TRADE  market 1: buy aggressor, 0.001 @ 30000 (maker 7/10, taker 8/20)
[private] FILL account 44 (sell maker): debit 0.001 of asset 1, credit 30 of asset 100 @ 30000
buyer account 55: 0.001 BTC available, 0 reserved (durable wal 5)
seller account 44: 30 USD available, 0 reserved (durable wal 5)
```

## Protocol notes

- **Amounts are 1e8 fixed point.** A price of `30_000.00` is `30_000 * 1e8`; a
  quantity of `0.001` is `0.001 * 1e8`. Balances can exceed 64 bits, so the wire
  carries 128-bit amounts (`protocol.Uint128`).
- **The command plane is request/response and durability-gated.** A `Committed`
  reply means the engine record is on disk. A business rejection is *also* a
  durable `Committed` outcome (`protocol.Rejected`), not a transport error.
- **Sequencing.** Set a stable, non-zero `client_id` per gateway. Sequences
  start at 1 and rise by 1 per applied command. On a gap the engine answers
  `NotApplied{expected_sequence}`; the client realigns and resends.
- **`Health` and `Balance` are unsequenced** point-in-time reads; `Balance`
  only returns state that is fully durable.
- **The feeds are best-effort UDP.** Track `(stream_epoch, packet_sequence)`
  with `gateway.GapTracker`: a missed packet means replay from the WAL, and a
  changed epoch means the publisher restarted and you must re-snapshot.

## Tests

```sh
go test ./...
```

The protocol tests lock the byte layout (e.g. a `PLACE` command is exactly one
64-byte cache line, matching the Rust crate's assertion).
