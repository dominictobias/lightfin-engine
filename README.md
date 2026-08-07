# lightfin

A single-instance trading engine. Every market's order book and every
account's balance live in one process, behind one write-ahead log and one
writer.

This is a deliberate simplification of the horizontally-scaled design in
`lightfin_scaled`, which split matching and accounting into separate processes
communicating over UDP, with accounts sharded by hash across accounting
instances. That split bought horizontal scale and fault isolation; it cost a
large, subtle distributed state machine to keep a trade atomic across a
network hop. Collapsing it into one process removes that machine entirely -
not by weakening the guarantee, but by removing the failure mode it defended
against.

## The core property

**One command produces exactly one durable record, and that record describes
the whole transition** - the hold taken, every fill with each maker's exact
remainder, the collateral handed back, and where the taker ended up.

The engine plans against in-memory state, journals the plan, and only then
applies it. Crucially, the live path and crash recovery call the *same* apply
function (`EngineState::apply`); there is no second mutation path that would
have to be proven equivalent. So after a crash there are exactly two possible
states: the record reached the log and the entire transition is present, or it
did not and none of it is.

There is no third state, because there is no longer any moment where a trade
is durable on one side of a network hop and not yet on the other.

### What that replaced

The sharded design needed all of the following to make a trade atomic across
two processes:

| Mechanism | Why it existed |
| --- | --- |
| Durable allocation record before any accounting RPC | So a lost reply could be re-driven against a known identity |
| Match batch with per-fill settlement leg ids | So each cross-shard leg was idempotent and replayable |
| Cross-shard capture/credit/release RPCs | Settlement itself, retried with backoff |
| Settlement-complete marker | A client could not be told `confirmed` without it |
| `recover_settlements` / `recover_compensations` | Resend unfinished legs; finish interrupted compensations |
| Per-market quarantine | Survive a replayed leg that deterministically rejects |
| Producer epochs + acknowledgement watermarks | Fence a crashed producer; bound the identity state |
| Allocation janitor | Reclaim holds whose command died between reserve and record |

None of it exists here. Four durable boundaries per trade became one, and the
ledger's per-command idempotency cache, retry watermark, and epoch
registration became a single bounded per-client dedupe window at the only
place a retry can actually enter the system.

## Layout

- `crates/wal` - append-only, group-commit write-ahead log with
  snapshot/replay recovery. Carried over unchanged; it was already
  single-shard and standalone.
- `crates/engine` - the fused venue domain: configuration, shared types,
  allocation-free price/time-priority matching, accounting, durable records,
  recovery, and snapshots. Matching and accounting remain isolated internal
  modules behind the engine's single transition boundary.
- `crates/protocol` - dependency-free, allocation-free fixed binary messages
  for trusted venue gateways and public market-data consumers.
- `crates/transport` - polling UDP order ingress, durable acknowledgements,
  durable balance reads, sequenced public and private event publication, and
  WAL-derived replay.
- `config/venue.example.toml` - example venue configuration.

## Order types

| Type/instruction | Behaviour |
| --- | --- |
| Limit GTC | Crosses through prices no worse than its limit; any remainder rests |
| Limit IOC | Crosses through prices no worse than its limit; remainder is cancelled |
| Market IOC | Crosses available prices through its required protection price; remainder is cancelled |
| Limit/market FOK | A read-only pass proves the full quantity is executable before the book changes |
| Post-only | Valid only for resting limit GTC; rejected in full if it would take any liquidity |
| Self-trade prevention | Cancel-newest: the walk halts at the first same-account maker, keeping fills already matched against others |

A market order requires a protection price, because reserving an unbounded
market notional is impossible.

### Deliberately unsupported

**Stop-limit and stop-market.** These cost a dormant-order slab, a cold
trigger-metadata slab, a pair of directional trigger indexes, and - by far the
most expensive part - a cascade planner in the durable coordinator that had to
defer and replan any command whose match could activate a stop owned by
another in-flight command. A venue that wants stops can trigger them from a
gateway that watches the public trade feed and submits an ordinary order,
which keeps that complexity out of the matching core entirely.

**Good-til-date.** This cost a durable deadline min-heap, a distinct
sequenced-expiry transition, and its own replay rule (replay must never remove
an order merely because the wall clock has passed its deadline). Venues that
need day orders have their clients cancel at the close - which is what
traditional venues largely do anyway.

## Build and test

```sh
cargo test --workspace
```

Benchmarks:

```sh
cargo bench -p engine --bench order_hot_path
cargo bench -p engine --bench book_ops
cargo bench -p lightfin-protocol --bench codec
cargo bench -p wal --bench group_commit
```

## Measured throughput

On an Apple-silicon laptop, release build, real WAL on a temp directory:

The protocol rows measure Lightfin's fixed 64-byte binary place-command
codec, whose design follows [FIX Simple Binary Encoding](https://fixprotocol.io/fix-simple-binary-encoding/)
principles without carrying the full FIX message vocabulary.

| Path | Cost | Throughput |
| --- | --- | --- |
| Protocol encode 64-byte place command | ~2.8 ns | ~354 M/s |
| Protocol decode 64-byte place command | ~3.8 ns | ~265 M/s |
| `matching` add resting limit (no I/O) | ~21 ns | ~46 M/s |
| `matching` add then fully take (no I/O) | ~48 ns / 2 ops | ~41 M/s |
| `engine` place resting limit (full durable path) | ~366 ns | ~2.7 M/s |
| `engine` rest then fully fill (full durable path) | ~706 ns / 2 cmds | ~2.8 M/s |

Wire decoding is below 1% of the full command path, and the matching core is
roughly 6%. The rest is record encoding, the WAL queue, the ledger, and
backpressure from group commit's `fsync`. Durability is not awaited per
command - group commit batches it, and a caller awaits its own record before
acking a client - so these are sustained ingest numbers, not per-command fsync
latency.

The practical conclusion for a 1M TPS target: the single-writer serial path is
comfortably inside budget on one core. The binding constraint is `fsync`
bandwidth and the client-facing transport, not matching.

## Configuration

Venue topology lives in a TOML file. Copy the example and edit it:

```sh
cp config/venue.example.toml config/venue.toml
```

`venue_id` is the stable owner of all durable state produced from that file.
The WAL directory is bound to a BLAKE3 fingerprint of the venue id plus every
market definition; startup compares it and **fails closed** on a mismatch
rather than replaying orders under different asset ids, ticks, lots, or
capacities.

Changing any market field, adding or removing a market, or changing
`venue_id` is an incompatible state change. There is no implicit in-place
migration: drain every open order through the normal cancel path, archive the
WAL directory, and start with a fresh one.

## Durability model

- **Group commit.** Appending never blocks on `fsync`. A background thread
  batches whatever arrived since its last pass and issues one `fsync` per
  batch, so throughput is bounded by disk bandwidth and batch size rather than
  per-entry `fsync` latency.
- **Acknowledgement.** `Engine::submit` returns a `Commit` carrying a
  durability handle. In-memory state advances immediately so the next command
  plans against it, but **a client must not be told the command succeeded
  until that handle resolves**. `submit_durable` does both.
- **Poisoning.** If applying the engine's own record fails, the log and the
  process disagree about what that record means. The engine refuses all
  further work rather than serving state the log does not back; a restart
  recovers from the log.
- **Snapshots.** `checkpoint` establishes a durable segment boundary, writes a
  snapshot of engine state at exactly that sequence, and reclaims the segments
  it covers. Books are not serialized - they are rebuilt from open orders in
  `priority_sequence` order, so FIFO priority never depends on hash-map
  iteration order.
- **Rejections are durable.** A refused command is journalled with its reason,
  so a client's retry replays the same answer instead of being matched again.

## Testing

`crates/engine/tests/crash_consistency.rs` drives a full lifecycle, then
truncates the log after every durable record in turn. At each boundary it
asserts that recovery is deterministic, that value is exactly conserved
(holdings equal net external funding, per asset), that every hold is backed by
an open order owing exactly that amount, that a trade is all-or-nothing, that
snapshotting preserves state, and that appending the records which never made
it converges on the exact uninterrupted terminal state. It also covers a
physically torn final write and a full command replay after a crash.

The value-conservation and hold-backing checks are worth calling out: in the
sharded design neither could be evaluated locally. A hold lived on an
accounting shard while the order owning it lived on a market-service, so "is
this hold backed?" was a distributed question answerable only by the
allocation janitor and producer retirement. Here both are exact assertions
over one process's state, cheap enough to run after every single operation.

## Trade-offs taken

- **No horizontal scale.** One process is the whole venue.
- **Blast radius.** A crash or a pathological book stalls every market and
  account at once, not one shard's worth.
- **No warm standby.** The sharded design shipped WAL to a standby;
  replication is not carried over here.
- **No public network API.** The partner-facing REST/WebSocket/FIX gateway owns
  authentication, entitlement checks, and rate limits. It sends trusted,
  sequenced binary commands to Lightfin over the narrow protocol documented in
  `docs/protocol.md`.
- **Private reads are projected.** Lightfin emits durable reservation, release,
  fill, and funding effects for a venue-owned account projection. Direct
  balance queries and snapshots are recovery/reconciliation tools, not the
  normal user-facing read path.
- **Terminal order ids are not retained.** Open orders are the authority. A
  client that reuses a terminal order id gets a fresh order rather than an
  `orderExpired` rejection.
