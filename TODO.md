# TODO

## Replication

Automatic failover, snapshot transfer, and failure tests are implemented.
Learner rejoin remains unsupported. See [replication.md](lightfin_engine/docs/replication.md).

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

### Scaling past one core

The per-core `Engine::submit` rate bounds the single writer. Scaling beyond
that rate means **sharding by market** across engine instances.

### Not doing

- **HTTP / async web frameworks (axum, etc.).** Wrong tool: HTTP-over-TCP adds
  framing bytes, parse CPU, and scheduler jitter, and buys nothing on the
  single-writer matching path. The protocol is intentionally small binary
  messages over UDP, never fragmented across datagrams.
