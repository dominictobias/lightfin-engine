# TODO

## Replication

Automatic failover, snapshot transfer, and failure tests are implemented.
Learner rejoin remains unsupported. See [replication.md](lightfin_engine/docs/replication.md).

## Correctness and recovery

- **Roll out off-cluster retention and drill the deployed environment.**
  Schedule captures on operations infrastructure and measure the recovery
  point and time using the venue's independent reconciliation records.
  Follow the [cluster recovery runbook](lightfin_engine/docs/cluster-recovery.md).

## Admin UI

Run the UI, operator API, and recovery workers on separate operations
infrastructure. Serve the dashboard from a shared cache populated by one
collector at a bounded cadence using existing health replies, checkpoint
logs, and venue-reported cursors. Show the sample age so operators can tell
when status is stale. Measure committed throughput and p99.9 latency under
realistic load with and without collection enabled.

- **Build a read-only admin dashboard.** Show the current leader and Raft
  term, the committed WAL sequence, and the latest checkpoint's sequence
  and age. Show each venue-reported projection cursor, its lag behind the
  commit watermark, and whether the cursor has expired.
- **Add recovery controls.** Use the same operator API for the UI and CLI
  to launch recovery jobs, show progress, and audit who requested and
  approved each action. Support rebuilding a
  venue projection from a committed snapshot and restoring a cluster from
  an off-cluster checkpoint and WAL suffix. Run replay and reconciliation
  in the recovery workers. Request a fresh engine snapshot only when a
  recovery job needs one. Restore into an isolated cluster, show
  reconciliation results for balances, open holds, and gateway sequence
  watermarks, and require explicit operator approval before reopening ingress.

## Shared trading features

- **Add durable market controls and live instrument lifecycle.** Start with
  sequenced pause/resume that blocks new matches while allowing cancels. Add
  listing and retirement without reseeding the WAL or disturbing other
  markets. Require the market administration grant for these commands.
  Publish status changes and test that they survive leader failover.
- **Add atomic amend/cancel-replace.** Recheck collateral and update the book
  in one durable transition, leaving the original live if the replacement
  fails. Preserve FIFO on same-price reductions in remaining quantity and
  assign new priority on price changes or size increases. Carry the result
  through the protocol, feeds and SDK.

## Venue SDKs

- **Defer additional venue SDKs until the venue-facing APIs stabilize.** Other
  roadmap work may change the command protocol and feeds. When this work
  resumes, use the Go SDK as the reference for protocol support, integration
  examples and tests.

## Venue-managed derivatives

Lightfin owns order sequencing, matching, market controls and replayable
executions. The venue owns pre-trade risk, positions, collateral, marks,
funding, liquidation, exercise and settlement.

The [venue-cleared matching contract](lightfin_engine/docs/venue-cleared-matching.md)
describes the engine changes and venue exposure lifecycle. A three-node
failover test verifies the existing committed fill identities.

- **Implement venue-cleared matching.** Reuse the deterministic book
  transitions and publish replayable executions and order outcomes for
  instruments cleared by the venue.
- **Write integration guides once the contract is ready.** Cover linear and
  inverse perps, European cash-settled options and American physically
  settled options. For each, map the instrument fields, commands to send,
  committed events to consume, and market lifecycle actions. Describe how
  the venue reconciles state and recovers from gaps and restarts.

## Performance / throughput

The engine is a **single writer** by design: one thread owns every book and the
ledger so the WAL is a single deterministic sequence. Matching for a market
cannot be parallelized without giving that up, so "more throughput" means making
the one hot thread do more per second and keeping everything else off its path —
not adding a different concurrency model.

Where it stands (3-node replicated cluster on c6id.2xlarge, `page-cache` sync,
checkpoints every 2 s): ~780K committed commands/s at 1024–4096 in flight,
p99.9 5.7 ms at 1024; 164 µs p50 at in-flight 1. Already done: `recvmmsg` /
`sendmmsg` batching, packed command, acknowledgement, and feed datagrams,
32 MiB socket buffers, spin-then-sleep idling (`--spin-micros`; a large
value busy-polls), batched raft proposals, background WAL writeback, and a
block-structured in-memory raft log. Measure before picking the next item; the
transport and consensus threads log `max_pass_micros` every 5 s.

See [EC2 performance experiments](lightfin_engine/docs/performance-experiments.md)
for feed packing, the CPU isolation profile, and rejected optimizations.
See [single-writer sweep measurements](lightfin_engine/README.md#single-writer-sweep-latency)
for the implemented maker traversal, event fan-out, and WAL payload limits.

- **Benchmark realistic books at the production durability setting.** Extend
  loadgen's one-maker/one-taker loop with deep books, mixed cancels and fills,
  and many active markets. Measure committed p99.9, feed drops and checkpoint
  stalls with both feeds enabled and `--sync-level data`.

### Scaling past one core

The per-core `Engine::submit` rate bounds the single writer. Scaling beyond
that rate means **sharding by market** across engine instances.
