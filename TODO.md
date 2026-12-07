# TODO

## Correctness and recovery

- **Enable scheduled off-cluster retention and drill the deployed environment.**
  Install the retention timer with the venue's capture adapter on operations
  infrastructure. Measure the recovery point and time using the venue's
  independent reconciliation records.
  Follow the [cluster recovery runbook](lightfin_engine/docs/cluster-recovery.md).

## Admin UI

- **Deploy the admin service on the venue's operations host.** Follow the
  [dashboard deployment instructions](lightfin_engine/docs/admin-dashboard.md#install-on-an-operations-host)
  and verify voter health and recovery plan access through the proxy.

## Venue SDKs

- **Defer additional venue SDKs until the venue-facing APIs stabilize.** Other
  roadmap work may change the command protocol and feeds. When this work
  resumes, use the Go SDK as the reference for protocol support, integration
  examples and tests.

## Performance / throughput

The engine is a **single writer** by design: one thread owns every book so the
WAL is a single deterministic sequence. Matching for a market
cannot be parallelized without giving that up, so "more throughput" means making
the one hot thread do more per second and keeping everything else off its path —
not adding a different concurrency model.

Where it stands (3-node replicated cluster on c6id.2xlarge, `page-cache` sync,
checkpoints every 2 s): ~780K committed commands/s at 1024–4096 in flight,
p99.9 5.7 ms at 1024; 164 µs p50 at in-flight 1. Already done: `recvmmsg` /
`sendmmsg` batching, packed command, acknowledgement, and feed datagrams,
32 MiB socket buffers, spin-then-sleep idling (`--spin-micros`; a large
value busy-polls), batched raft proposals, background WAL writeback, a
block-structured in-memory raft log, and a reusable WAL record encoding
buffer. Measure before picking the next item. The transport and consensus
threads log `max_pass_micros` every 5 s.

See [performance experiments](lightfin_engine/docs/performance-experiments.md)
for deep-book results, feed packing, the CPU isolation profile, and rejected
optimizations.
See [single-writer sweep measurements](lightfin_engine/README.md#single-writer-sweep-latency)
for the implemented maker traversal, event fan-out, and WAL payload limits.

### Scaling past one core

The per-core `Engine::submit` rate bounds the single writer. Scaling beyond
that rate means **sharding by market** across engine instances.

## Convenience / dev-ops simplifications

Look to reduce and simplify setup/deployment/backups to as cose to single command(s) as possible, and also reduce docs/knowledge overhead. If we have to go a bit more opiniated on tooling that helps with that, that's fine. So long as it doesn't introduce performance overhead and more services (so likely not K8 for example).
