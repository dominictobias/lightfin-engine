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
infrastructure. The [admin dashboard](lightfin_engine/docs/admin-dashboard.md)
shows cluster, venue projection, and market catalog status from a shared
collector cache. Authorized operators can manage market lifecycle.

- **Add recovery controls.** Use the same operator API for the UI and CLI
  to launch recovery jobs, show progress, and audit who requested and
  approved each action. Support rebuilding a
  venue projection from a committed snapshot and restoring a cluster from
  an off-cluster checkpoint and WAL suffix. Run replay and reconciliation
  in the recovery workers. Request a fresh engine snapshot only when a
  recovery job needs one. Restore into an isolated cluster, show
  reconciliation results for open orders and gateway sequence
  watermarks, and require explicit operator approval before reopening ingress.

## Shared trading features

- **Add atomic amend/cancel-replace.** Apply the venue-authorized replacement and update the book
  in one durable transition, leaving the original live if the replacement
  fails. Preserve FIFO on same-price reductions in remaining quantity and
  assign new priority on price changes or size increases. Carry the result
  through the protocol, feeds and SDK.

## Venue SDKs

- **Defer additional venue SDKs until the venue-facing APIs stabilize.** Other
  roadmap work may change the command protocol and feeds. When this work
  resumes, use the Go SDK as the reference for protocol support, integration
  examples and tests.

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

See [performance experiments](lightfin_engine/docs/performance-experiments.md)
for deep-book results, feed packing, the CPU isolation profile, and rejected
optimizations.
See [single-writer sweep measurements](lightfin_engine/README.md#single-writer-sweep-latency)
for the implemented maker traversal, event fan-out, and WAL payload limits.

### Scaling past one core

The per-core `Engine::submit` rate bounds the single writer. Scaling beyond
that rate means **sharding by market** across engine instances.
