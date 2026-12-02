# TODO

## Replication

Automatic failover, snapshot transfer, and failure tests are implemented.
Learner rejoin remains unsupported. See [replication.md](lightfin_engine/docs/replication.md).

## Correctness and recovery

- **Enforce the commit boundary on feed replay.** The replay helpers read the
  local WAL to its end, which can include an uncommitted Raft suffix. Replay
  through a captured commit watermark and handle concurrent compaction. Test
  both feeds with a locally persisted suffix that gets overwritten after
  failover.
- **Preflight settlement and funding arithmetic.** A fill can overflow a
  maker or taker credit during apply, and per-asset funding totals currently
  saturate. Enforce exact, checked bounds and journal a rejection for a
  multi-fill order or deposit that exceeds them. Verify balances and holds
  stay intact across restart.
- **Ship a snapshot-to-live recovery reference for venue integrations.** Take
  a snapshot at a committed sequence, replay in bounded batches, and rejoin
  the live feed by cursor. Exercise UDP loss, epoch changes and expired
  cursors. The Go example should apply each private WAL record and its cursor
  in one transaction. The venue chooses the reliable transport.
- **Prove restore and reconciliation after loss of the cluster.** Retain
  committed checkpoints and a log suffix off-cluster. Drill restoring them
  into an isolated cluster and reconcile balances, open holds and gateway
  sequence watermarks before reopening ingress.

## Shared trading features

- **Add durable market controls and live instrument lifecycle.** Start with
  sequenced pause/resume that blocks new matches while allowing cancels. Add
  listing and retirement without reseeding the WAL or disturbing other
  markets. Publish status changes and test that they survive leader failover.
- **Scope permissions on the trusted command plane.** Bind sequence streams
  to configured gateway identities and separate trading, funding and market
  administration permissions. Reject unauthorized requests before they reach
  the engine or consume a sequence.
- **Add atomic amend/cancel-replace.** Recheck collateral and update the book
  in one durable transition, leaving the original live if the replacement
  fails. Preserve FIFO on same-price reductions in remaining quantity and
  assign new priority on price changes or size increases. Carry the result
  through the protocol, feeds and SDK.

## Venue-managed derivatives

Lightfin owns order sequencing, matching, market controls and replayable
executions. The venue owns pre-trade risk, positions, collateral, marks,
funding, liquidation, exercise and settlement.

- **Validate the matching contract for venue-cleared instruments.** The
  current place path reserves spot assets and settles both legs. Identify the
  smallest changes needed to reuse matching with venue-authorized orders and
  venue-owned settlement. Trace how the venue reserves exposure through
  partial fills, amendments, cancels and uncertain acknowledgements. Verify
  that committed fills carry stable identities for reconciliation after
  failover.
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

- **Benchmark realistic books at the production durability setting.** Extend
  loadgen's one-maker/one-taker loop with deep books, mixed cancels and fills,
  and many active markets. Measure committed p99.9, feed drops and checkpoint
  stalls with both feeds enabled and `--sync-level data`.
- **Bound the work and record size of a single command.** Put a limit on
  maker traversal and event fan-out as well as quantity. Verify FOK remains
  all-or-nothing and that commands exceeding the work or WAL size budget
  receive a durable outcome. Measure how a deep sweep affects unrelated
  markets on the same writer.

### Scaling past one core

The per-core `Engine::submit` rate bounds the single writer. Scaling beyond
that rate means **sharding by market** across engine instances.
