# lightfin

A single-instance trading engine. Every market's order book and every
account's balance live in one process, behind one write-ahead log and one
writer.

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

There is no intermediate durable state: reservation, matching, settlement,
collateral release, and any resting remainder are one transition. Venue
retries are handled by a bounded per-venue dedupe window at command ingress.

## Layout

- `crates/wal` - append-only, group-commit write-ahead log with
  snapshot/replay recovery.
- `crates/engine` - the fused venue domain: configuration, shared types,
  allocation-free price/time-priority matching, accounting, durable records,
  recovery, and snapshots. Matching and accounting remain isolated internal
  modules behind the engine's single transition boundary.
- `crates/protocol` - allocation-free FIX SBE messages
  for trusted venue gateways and public market-data consumers.
- `crates/transport` - polling UDP order ingress, committed acknowledgements,
  committed balance reads, sequenced public and private event publication, and
  WAL-derived replay.
- `crates/consensus` - Raft integration (raft-rs): the WAL as the durable
  Raft log store, the TCP peer plane, the replica driver that turns quorum
  commit into the engine's visibility gate, and the `DriverService` that runs
  it off the matching thread; see `docs/replication.md`.
- `crates/loadgen` - `lightfin-loadgen`, a UDP command-plane load generator
  that measures committed throughput and latency; see `docs/ec2-cluster.md`.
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
need day orders have their traders cancel at the close - which is what
traditional venues largely do anyway.

## Build and test

Building requires a `protoc` binary on PATH (`brew install protobuf` or your
distro's package) for the `raft` crate's generated message types.

```sh
cargo test --workspace
```

Benchmarks:

```sh
cargo bench -p engine --bench order_hot_path
cargo bench -p engine --bench book_ops
cargo bench -p lightfin-protocol --bench codec
cargo bench -p wal --bench group_commit
cargo bench -p lightfin-consensus --bench raft_quorum
```

## Measured throughput

On an Apple-silicon laptop, release build, real WAL on a temp directory:

The table below is the historical baseline from before the SBE migration.
The SBE place frame also takes 64 bytes. On an Apple M4 Max the protocol
benchmark measured about 2.27 ns to encode and 3.78 ns to decode after the
migration. The release load generator averaged about 90,600 committed commands
per second with SBE and 90,000 with the previous codec across three runs each.
Both used three local nodes, page-cache sync, 1,024 commands in flight, packed
UDP, enabled feed publishers, and 150,000 measured commands per run. These
runs measured the engine wire path. See the [current venue schema and
framing](docs/protocol.md) and [venue SDK](../sdk/go/README.md).

| Path | Cost | Throughput |
| --- | --- | --- |
| Protocol encode 64-byte place command | ~2.8 ns | ~354 M/s |
| Protocol decode 64-byte place command | ~3.8 ns | ~265 M/s |
| `matching` add resting limit (no I/O) | ~21 ns | ~46 M/s |
| `matching` add then fully take (no I/O) | ~48 ns / 2 ops | ~41 M/s |
| `engine` place resting limit (local ingest, async durability) | ~366 ns | ~2.7 M/s |
| `engine` rest then fully fill (local ingest, async durability) | ~706 ns / 2 cmds | ~2.8 M/s |
| `engine` rest/fill, single-node local commit | ~5.0 ms / 4096 cmds | ~814 K/s |
| `engine` single-node commit, `barrier` sync (macOS) | ~1.7 ms / 4096 cmds | ~2.4 M/s |
| `engine` single-node commit, `page-cache` sync | ~1.8 ms / 4096 cmds | ~2.2 M/s |
| `raft` rest/fill, three-node quorum commit | ~1.66 s / 4096 cmds | ~2.5 K/s |
| `raft` three-node quorum commit, `page-cache` sync | ~1.28 s / 4096 cmds | ~3.2 K/s |

Wire decoding is below 1% of the full command path, and the matching core is
roughly 6%. The rest is record encoding, the WAL queue, the ledger, and
backpressure from group commit's `fsync`. Durability is not awaited per
command - group commit batches it, and a caller awaits its own record before
acking a venue - so these are sustained ingest numbers, not per-command fsync
latency. The two committed rows use the same alternating rest/fill workload,
4096-command samples, 256-command ingress batches, and real `fsync`. Neither
row stalls ingress on an earlier batch's durability: the single-node row
keeps a bounded window of ingress batches in flight - as production does -
and completes once every record is locally fsynced. The Raft row runs a real
three-node cluster with localhost TCP, a separate WAL directory for every
replica, follower apply, and completion at the leader's quorum commit
watermark. Election, initial funding, and shutdown are excluded. Neither row
includes UDP order ingress or acknowledgement transmission.

On this machine, waiting for local durability reduces the comparable rate
from roughly 2.8 M ingest/s to ~814 K committed/s (~3.5x). The bound is the
durability boundary itself: on macOS, Rust's `sync_data` issues
`F_FULLFSYNC` (~5 ms here, with much larger tails), and each flush covers at
most one `max_batch` (4096) group commit, so committed throughput is
`max_batch / fsync latency`. Linux `fdatasync` on server NVMe is far
cheaper, so this is a conservative floor. The sync-level rows prove the
point from the other side: weakening the boundary (`--sync-level barrier`
or `page-cache`, see the durability model below) returns single-node
committed throughput to the ingest ceiling (~2.2-2.4 M/s) - the boundary
was the entire gap. Adding three-node Raft reduces committed throughput by
a further ~300x, to roughly 2.5 K/s, and the page-cache row shows why sync
levels cannot rescue it: removing every follower fsync recovers only ~1.3x,
so with a pipelined single-node baseline, consensus batching - not
persistence - is now essentially the entire gap from ingest to quorum
commit.

The Raft number is a local comparison and regression baseline, not a
production capacity claim. Loopback removes LAN latency, while all three
replicas sharing one CPU package and physical SSD adds contention that three
hosts would not have. It nevertheless changes the practical conclusion for a
1M TPS target: the single-writer committed path is within reach of budget
even under macOS's slow `F_FULLFSYNC`, but the current replicated path is
not. Consensus persistence and batching must be measured and optimized
before making a replicated throughput claim; matching itself is not the
binding constraint.

### Single-writer sweep latency

The `intermarket` benchmark runs an IOC probe on an empty second market
sharing the same writer as a 4,096-order book at one price. It times a probe
alone or a sweep immediately followed by the probe, through the return from
`Engine::submit`. It replenishes consumed makers outside the timer. The WAL
uses `data` sync and flushes in the background.

| Probe workload | Before limits (`731862c`) | With limits |
| --- | ---: | ---: |
| Probe alone | 0.73 µs | 1.04 µs |
| After a successful 256-maker FOK | 31.19 µs | 30.23 µs |
| After a FOK requesting 4,097 makers from the 4,096-order book | 8.51 µs | 1.56 µs |

The macOS arm64 run used 20 samples per case. The oversized order previously
walked the entire book before returning `NotFillable`. It now returns
`OrderWorkLimit` after inspecting 256 makers. The successful sweep still
occupies roughly 30 µs on the shared writer. The protocol defines both the
maker and WAL payload budgets. [Order work limits](docs/protocol.md#order-work-limits)

```sh
cargo bench -p lightfin-engine --bench order_hot_path -- \
  intermarket --warm-up-time 1 --measurement-time 3 --sample-size 20
```

## Configuration

Venue topology and [gateway grants](docs/protocol.md#gateway-permissions)
live in a TOML file. Copy the example and edit it:

```sh
cp config/venue.example.toml config/venue.toml
```

`venue_id` is the stable owner of all durable state produced from that file.
The WAL directory is bound to a BLAKE3 fingerprint of the venue id plus every
market definition; startup compares it and **fails closed** on a mismatch
rather than replaying orders under different asset ids, ticks, lots, or
capacities.

Gateway grants are loaded at startup. Deploy the same grants to all voters.
The example authorizes loopback sources for the local Go demo and load
generator.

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
  commitment handle. In-memory state advances immediately so the next command
  plans against it, but **a venue must not be told the command succeeded
  until that handle resolves**. `submit_committed` does both. Single-instance,
  a record commits when it is locally fsynced; under replication (see
  `docs/replication.md`) commitment additionally requires quorum durability,
  and every visibility gate already reads the commit watermark.
- **Sync levels.** What each group-commit boundary forces is configurable
  (`WalTuning::sync`, server flag `--sync-level`), following Aeron Archive's
  `sync.level`: `page-cache` (0) acknowledges from the OS page cache,
  `barrier` (macOS `F_BARRIERFSYNC`) orders writes without forcing the device
  cache, `data` (1, the default) is the classical fsynced WAL, `all` (2) adds
  file metadata. Levels below `data` survive any process crash but can lose
  the acknowledged tail on power failure; segment rotation, checkpoints, and
  consensus hard state remain fully forced at every level. See
  `docs/engine.md` for the trade-off table and `docs/replication.md` for what
  weaker levels mean under quorum commitment.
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
  so a venue's retry replays the same answer instead of being matched again.

## Testing

`crates/engine/tests/crash_consistency.rs` drives a full lifecycle, then
truncates the log after every durable record in turn. At each boundary it
asserts that recovery is deterministic, that value is exactly conserved
(holdings equal net external funding, per asset), that every hold is backed by
an open order owing exactly that amount, that a trade is all-or-nothing, that
snapshotting preserves state, and that appending the records which never made
it converges on the exact uninterrupted terminal state. It also covers a
physically torn final write and a full command replay after a crash.

Value conservation and hold backing are exact assertions over the engine's
state, cheap enough for the crash-consistency suite to run after every single
operation.

## Trade-offs taken

- **Single instance.** One process is the whole venue.
- **Blast radius.** A crash or a pathological book stalls every market and
  account at once.
- **No warm standby.** Replication is not implemented yet; the plan is
  `docs/replication.md`.
- **No public network API.** The partner-facing REST/WebSocket/FIX gateway owns
  authentication, entitlement checks, and rate limits. It sends trusted,
  sequenced binary commands to Lightfin over the narrow protocol documented in
  `docs/protocol.md`.
- **Private reads are projected.** Lightfin emits durable reservation, release,
  fill, and funding effects for a venue-owned account projection. Direct
  balance queries and snapshots are recovery/reconciliation tools, not the
  normal user-facing read path.
- **Terminal order ids are not retained.** Open orders are the authority. A
  venue that reuses a terminal order id gets a fresh order rather than an
  `orderExpired` rejection.
